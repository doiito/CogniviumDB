package io.cogniviumdb;

import java.math.BigInteger;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;
import static io.cogniviumdb.RetentionTestJson.json;
import static io.cogniviumdb.TransportTestSupport.*;

/** Real socket checks; saved report comparison is caller-owned, never a client cache. */
public final class RetentionScrubLiveTest {
    private RetentionScrubLiveTest() {}
    private static CogniviumClient client(String base,String token) throws ClientException {
        return new CogniviumClient(ClientConfig.builder(base,token).allowInsecureLoopback(true).requestTimeoutMillis(5000).build());
    }
    private static void denied(CogniviumClient client,int status,RetentionScrubRequest request) throws Exception {
        try {client.scrubRetentionGeneration(BigInteger.ONE,request);throw new AssertionError("missing scrub failure");}
        catch (ApiException error) {
            equal(status,error.getStatus());
            if (error.retentionBuildProgress()!=null || error.toString().contains("schedule.data")) {throw new AssertionError("failure proof/leak");}
        }
    }
    private static Map<String,Object> values(RetentionScrubResponse value) {
        Map<String,Object> result=new LinkedHashMap<String,Object>();
        result.put("generation",value.generation());result.put("state",value.state().wireValue());result.put("base_seq",value.baseSeq());
        result.put("catalog_revision",value.catalogRevision());result.put("scope",value.scope());result.put("full_artifact",value.fullArtifact());
        result.put("checked_artifacts",value.checkedArtifacts());result.put("checked_dependencies",value.checkedDependencies());
        result.put("checked_pages",value.checkedPages());result.put("checked_bytes",value.checkedBytes());result.put("examined_candidates",value.examinedCandidates());
        result.put("logical_io_bytes",value.logicalIoBytes());result.put("device_read_bytes",value.deviceReadBytes());
        result.put("device_write_bytes",value.deviceWriteBytes());result.put("device_metadata_operations",value.deviceMetadataOperations());return result;
    }
    public static void main(String[] args) throws Exception {
        if (args.length!=3) {throw new AssertionError("phase/base/proof required");}
        String phase=args[0];Path path=Paths.get(args[2]);
        if (!Arrays.asList("before","damaged","restored","after").contains(phase)) {throw new AssertionError("unknown phase");}
        try (CogniviumClient client=client(args[1],"native-scrub")) {
            if (phase.equals("damaged")) {denied(client,500,null);System.out.println("RETENTION SCRUB JAVA damaged PASS");return;}
            if (phase.equals("before")) {
                for (String token:new String[] {"read-key","tenant-manager"}) {
                    try (CogniviumClient observer=client(args[1],token)) {denied(observer,403,null);}
                }
                denied(client,503,RetentionScrubRequest.defaults().withLimits(RetentionInspectionLimits.defaults().withMaximumMetadataOperations(BigInteger.ONE)));
            }
            RetentionScrubResponse first=client.scrubRetentionGeneration(BigInteger.ONE);
            RetentionScrubResponse second=client.scrubRetentionGeneration("1");equal(values(first),values(second));
            equal(BigInteger.ONE,first.generation());equal(RetentionLifecycleState.READY,first.state());equal("base_artifact",first.scope());
            if (!first.fullArtifact()||first.checkedArtifacts().signum()<=0||first.deviceReadBytes().signum()<=0||first.deviceWriteBytes().signum()!=0) {throw new AssertionError("incomplete base proof");}
            byte[] body=bytes(json(values(first)));
            if (phase.equals("before")) {Files.write(path,body,StandardOpenOption.CREATE_NEW,StandardOpenOption.WRITE);}
            else {
                if (Files.size(path)<=0||Files.size(path)>2048) {throw new AssertionError("saved proof bound");}
                equal(JsonObjectParser.parseExact(Files.readAllBytes(path)),values(first));
            }
        }
        System.out.println("RETENTION SCRUB JAVA "+phase+" PASS");
    }
}
