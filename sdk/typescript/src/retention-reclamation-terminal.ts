import { ProtocolError } from "./errors.js";
import { parseExactJson } from "./exact-json.js";
import { boolean, closed, uint } from "./retention.js";
import { validTrace } from "./retention-contract.js";
import type { TerminalCommand } from "./retention-reclamation.js";
import type { RetentionTerminalHttpResponse, RetentionTerminalProgress } from "./retention-reclamation-models.js";

const invalid = (): never => { throw new ProtocolError("invalid original retention terminal receipt"); };
export function parseTerminal(body: Uint8Array, command: TerminalCommand): RetentionTerminalHttpResponse {
  if (body.byteLength > 8192) return invalid();
  const item = closed(parseExactJson(body),["receipt","physical_progress"]);
  const receipt = closed(item.receipt,["operation","generations","state","commit_seq","trace_id","idempotent_replay"]);
  const commitSeq = uint(receipt.commit_seq), replay = boolean(receipt.idempotent_replay);
  if (!Array.isArray(receipt.generations) || receipt.generations.length !== command.generations.length) return invalid();
  const generations = (receipt.generations as unknown[]).map(uint);
  if (generations.some((value,index) => value !== command.generations[index]) || receipt.operation !== command.operation ||
      receipt.state !== "reclaimed" || commitSeq === 0n || !validTrace(receipt.trace_id) || replay === (item.physical_progress !== null)) return invalid();
  let progress: RetentionTerminalProgress | null = null;
  if (item.physical_progress !== null) {
    const raw = closed(item.physical_progress,["quarantined","quarantined_bytes","physical_pending"]);
    const quarantined = uint(raw.quarantined), quarantinedBytes = uint(raw.quarantined_bytes), physicalPending = uint(raw.physical_pending);
    const total = quarantined + physicalPending;
    if (total > 18446744073709551615n || total > BigInt(generations.length) ||
        (command.operation === "reclaim_retired" && total !== BigInt(generations.length)) ||
        (quarantined === 0n && quarantinedBytes !== 0n)) return invalid();
    progress = Object.freeze({quarantined,quarantinedBytes,physicalPending});
  }
  return Object.freeze({receipt:Object.freeze({operation:command.operation,generations:Object.freeze(generations),state:"reclaimed",
    commitSeq,traceId:receipt.trace_id,idempotentReplay:replay}),physicalProgress:progress});
}
