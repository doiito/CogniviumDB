"""The diagnostic parser must not silently lose concurrent unfinished sync calls."""
import json
from pathlib import Path
import sys
import unittest

sys.dont_write_bytecode=True
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'lib'))
import retention_deadline_trace as trace


class RetentionDeadlineTraceTests(unittest.TestCase):
    def event(self,stage,stamp,elapsed,error=None,calls=4):
        return trace.PREFIX+json.dumps({'case':'case','variant':'resident','root':'/test/root','pid':1,
            'thread':'case','stage':stage,'unix_ns':str(stamp),'elapsed_us':elapsed,'remaining_us':0,
            'source_calls':calls,'error':error})

    def test_complete_and_interleaved_unfinished_preserve_start_duration_and_path(self):
        body='\n'.join([
            '11 1.000000 fsync(3</test/root/owner.cgm.tmp> <unfinished ...>',
            '12 1.100000 fdatasync(4</test/other/run-00000000000000000001.cgs>) = 0 <0.200000>',
            '11 1.400000 <... fsync resumed>) = 0 <0.400000>',
            '11 1.500000 +++ exited with 0 +++',
        ])
        calls=trace.parse_sync(body)
        self.assertEqual(len(calls),2)
        self.assertEqual(calls[1],trace.Sync(11,1_000_000_000,400_000_000,'fsync','/test/root/owner.cgm.tmp',0))

    def test_sync_errors_retained(self):
        calls=trace.parse_sync('11 1.000000 fsync(3</test/root>) = -1 EIO (Input/output error) <0.001000>')
        self.assertEqual(calls[0].result,-1)

    def test_unmatched_duplicate_wrong_op_and_unknown_lines_rejected(self):
        first='11 1.000000 fsync(3</test/root> <unfinished ...>'
        for body in [first,first+'\n'+first,'11 1.000000 <... fsync resumed>) = 0 <0.1>',
                first+'\n11 1.100000 <... fdatasync resumed>) = 0 <0.1>',
                first+'\n11 1.100000 +++ killed by SIGKILL +++',
                '11 1.000000 fsync(3) = 0 <0.1>','11 1.000000 fsync(3</test/root>) = 0',
                'unrecognized fsync output','11 1.000000 openat(3) = 0 <0.1>','']:
            with self.subTest(body=body),self.assertRaises(ValueError):trace.parse_sync(body)

    def test_stage_closed_types_and_empty_rejected(self):
        original=json.loads(self.event('scope_start',1_000_000_000,0).removeprefix(trace.PREFIX))
        for field,value in [('extra',1),('pid',True),('unix_ns',1),('remaining_us',-1),('thread',None),('error',True)]:
            item=dict(original);item[field]=value
            with self.subTest(field=field),self.assertRaises(ValueError):trace.parse_stages(trace.PREFIX+json.dumps(item))
        with self.assertRaises(ValueError):trace.parse_stages('no events')

    def test_phase_identity_excludes_sibling_root_and_preserves_early_expiry(self):
        events=trace.parse_stages(self.event('scope_start',1_000_000_000,0)+'\n'+
            self.event('publication_return',2_000_000_000,1_000_000,'IO_OPERATION_DEADLINE'))
        calls=trace.parse_sync('11 1.000000 fsync(3</test/root/owner.cgm.tmp>) = 0 <0.500000>\n'+
            '12 1.000000 fsync(3</test/root-other/owner.cgm.tmp>) = 0 <0.900000>')
        result=trace.correlate(events,calls)[0]
        self.assertEqual(result['phase'],'not_reached_replay');self.assertEqual(result['sync_calls'],1)
        self.assertEqual(result['sync_overlap_ns'],500_000_000);self.assertEqual(result['non_sync_interval_ns'],500_000_000)
        self.assertEqual(result['source_calls'],4);self.assertEqual(result['original_error'],'IO_OPERATION_DEADLINE')

    def test_replay_phase_and_boundary_overlap(self):
        events=trace.parse_stages('\n'.join([
            self.event('scope_start',1_000_000_000,0),self.event('first_replay',1_500_000_000,500_000,calls=5),
            self.event('replay_wait_expired',2_000_000_000,1_000_000,calls=5),
            self.event('publication_return',2_100_000_000,1_100_000,'DEADLINE_EXCEEDED',5)]))
        calls=trace.parse_sync('11 0.900000 fsync(3</test/root>) = 0 <0.200000>')
        result=trace.correlate(events,calls)[0]
        self.assertEqual(result['phase'],'replay_wait_expired');self.assertEqual(result['sync_overlap_ns'],100_000_000)

    def test_missing_duplicate_clock_drift_or_overlapping_threads_rejected(self):
        start=self.event('scope_start',1_000_000_000,0)
        end=self.event('publication_return',2_000_000_000,1_000_000)
        calls=trace.parse_sync('11 1.000000 fsync(3</test/root>) = 0 <0.200000>')
        for body in [start,start+'\n'+start+'\n'+end,start+'\n'+self.event('publication_return',3_000_000_000,1_000_000)]:
            with self.subTest(body=body),self.assertRaises(ValueError):trace.correlate(trace.parse_stages(body),calls)
        other=trace.parse_sync('12 1.000000 fsync(3</test/root/owner.cgm.tmp>) = 0 <0.200000>')
        with self.assertRaises(ValueError):trace.correlate(trace.parse_stages(start+'\n'+end),calls+other)

    def test_classification_and_fractional_nanoseconds(self):
        self.assertEqual(trace.classify('/test/run-00000000000000000001.cgs'),'scratch_run')
        self.assertEqual(trace.classify('/test/owner.cgm.tmp'),'scratch_owner')
        self.assertEqual(trace.nanoseconds('1.000000001'),1_000_000_001)
        with self.assertRaises(ValueError):trace.nanoseconds('1.0000000001')

    def test_unavailable_resume_and_confirmed_kill_preserve_identity_not_duration(self):
        body = ('11 1.000000 fsync(3</test/root> <unfinished ...>\n'
                '12 1.100000 fdatasync(4</test/other>) = 0 <0.010000>\n'
                '11 1.400000 <... fsync resumed>) = ?\n'
                '11 1.401000 +++ killed by SIGKILL +++')
        calls, terminated = trace.parse_sync_trace(body, allow_terminated=True)
        self.assertEqual(len(calls), 1)
        self.assertEqual(terminated, [trace.TerminatedSync(
            11, 1_000_000_000, 1_400_000_000, 1_401_000_000, 'fsync', '/test/root', 'SIGKILL')])
        self.assertFalse(hasattr(terminated[0], 'duration_ns'))
        self.assertFalse(hasattr(terminated[0], 'result'))
        with self.assertRaises(ValueError): trace.parse_sync(body)

    def test_direct_unavailable_and_unfinished_termination_remain_explicit(self):
        complete = '12 1.000000 fsync(4</other>) = 0 <0.010000>\n'
        for first, unavailable in [('11 1.100000 fsync(3</test/root>) = ?', 1_100_000_000),
                                   ('11 1.100000 fsync(3</test/root> <unfinished ...>', None)]:
            body = complete + first + '\n11 1.200000 +++ killed by SIGTERM +++'
            calls, terminated = trace.parse_sync_trace(body, allow_terminated=True)
            self.assertEqual(len(calls), 1)
            self.assertEqual(terminated[0].unavailable_ns, unavailable)
            self.assertEqual(terminated[0].signal, 'SIGTERM')
            with self.assertRaises(ValueError): trace.parse_sync(body)

    def test_unconfirmed_wrong_exit_reused_tid_and_backwards_termination_reject(self):
        prefix = ('12 1.000000 fsync(4</other>) = 0 <0.010000>\n'
                  '11 1.100000 fsync(3</test/root>) = ?\n')
        for suffix in ['', '11 1.200000 +++ exited with 0 +++',
                       '11 1.200000 +++ killed by SIGSEGV +++',
                       '12 1.200000 +++ killed by SIGKILL +++',
                       '11 1.200000 fsync(3</test/root>) = 0 <0.010000>',
                       '11 1.200000 <... fsync resumed>) = ?',
                       '11 1.000000 +++ killed by SIGKILL +++']:
            with self.subTest(suffix=suffix), self.assertRaises(ValueError):
                trace.parse_sync_trace(prefix + suffix, allow_terminated=True)

    def test_unknown_syntax_path_or_resume_mismatch_is_not_a_terminated_call(self):
        complete = '12 1.000000 fsync(4</other>) = 0 <0.010000>\n'
        for first in ['11 1.100000 fsync(3) = ?', '11 1.100000 fsync(3</root>) = ? <0.1>',
                      '11 1.100000 fsync(3</root>, garbage) = ?',
                      '11 1.100000 fsync(3</root>, garbage <unfinished ...>']:
            with self.subTest(first=first), self.assertRaises(ValueError):
                trace.parse_sync_trace(complete + first + '\n11 1.200000 +++ killed by SIGKILL +++',
                                       allow_terminated=True)


if __name__=='__main__':unittest.main()
