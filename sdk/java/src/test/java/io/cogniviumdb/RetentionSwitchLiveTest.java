package io.cogniviumdb;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.math.BigInteger;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermissions;

/** Actual default transport, least privilege, original Active receipts and TERM replay. */
public final class RetentionSwitchLiveTest {
    private RetentionSwitchLiveTest() {}
    private static void require(boolean value,String message) { if (!value) { throw new AssertionError(message); } }
    private static CogniviumClient client(String base,String token) throws ClientException {
        return new CogniviumClient(ClientConfig.builder(base,token).allowInsecureLoopback(true).requestTimeoutMillis(5000).build());
    }
    private static void expected(ApiException error,int status,String code) throws ClientException {
        require(error.getStatus()==status && code.equals(error.getCode()) && !error.isRetryable(),"unexpected API error");
        require(error.retentionBuildProgress()==null,"switch fake build progress");
    }
    private static void same(RetentionWriteResponse actual,String[] original) {
        require(actual.generation().toString().equals(original[0]) && actual.commitSeq().toString().equals(original[1])
                && actual.traceId().equals(original[2]) && actual.state().wireValue().equals(original[3]) && actual.idempotentReplay(),"original receipt changed");
    }
    private static String[] snapshot(RetentionWriteResponse receipt) {
        return new String[] {receipt.generation().toString(),receipt.commitSeq().toString(),receipt.traceId(),receipt.state().wireValue()};
    }
    private static void prepare(CogniviumClient client,int generation) throws Exception {
        RetentionWriteResponse registered = client.registerRetentionGeneration(new RetentionRegisterRequest("retention.paged","{\"version\":1}"),"java-register-"+generation);
        require(registered.generation().equals(BigInteger.valueOf(generation)),"registered identity");
        client.buildRetentionGeneration(BigInteger.valueOf(generation),null,"java-build-"+generation);
    }
    public static void main(String[] arguments) throws Exception {
        require(arguments.length==3,"phase/base/receipts required");
        String phase=arguments[0],base=arguments[1]; Path path=Paths.get(arguments[2]);
        BigInteger three=BigInteger.valueOf(3),four=BigInteger.valueOf(4);
        RetentionSwitchRequest first=new RetentionSwitchRequest(BigInteger.ONE),next=new RetentionSwitchRequest(three),back=new RetentionSwitchRequest(four);
        String[][] original=new String[3][4];
        try (CogniviumClient client=client(base,"native-manager")) {
            if ("before".equals(phase)) {
                for (String token : new String[] {"read-key","tenant-manager"}) {
                    try (CogniviumClient denied=client(base,token)) {
                        RetentionSwitchRequest wrong=new RetentionSwitchRequest(BigInteger.valueOf(999));
                        try { denied.activateRetentionGeneration(three,wrong,"java-denied"); throw new AssertionError("activate authorization bypass"); }
                        catch (ApiException error) { expected(error,403,"FORBIDDEN"); }
                        try { denied.rollbackRetentionGeneration(three,wrong,"java-denied"); throw new AssertionError("rollback authorization bypass"); }
                        catch (ApiException error) { expected(error,403,"FORBIDDEN"); }
                    }
                }
                prepare(client,3);
                try { client.activateRetentionGeneration(three,new RetentionSwitchRequest(BigInteger.valueOf(999)),"java-first"); throw new AssertionError("CAS bypass"); }
                catch (ApiException error) { expected(error,409,"RETENTION_SWITCH_CAS"); }
                RetentionWriteResponse active=client.activateRetentionGeneration(three,first,"java-first");
                prepare(client,4);
                RetentionWriteResponse nextActive=client.activateRetentionGeneration(four,next,"java-next");
                try (CogniviumClient observer=client(base,"read-key")) { require(observer.retentionGeneration(three,null).state()==RetentionLifecycleState.RETIRED,"old generation not retired"); }
                same(client.activateRetentionGeneration(three,first,"java-first"),snapshot(active));
                RetentionWriteResponse rolled=client.rollbackRetentionGeneration(three,back,"java-back");
                require(active.commitSeq().intValueExact()==11 && nextActive.commitSeq().intValueExact()==14 && rolled.commitSeq().intValueExact()==15,"original commit sequence");
                original=new String[][] {snapshot(active),snapshot(nextActive),snapshot(rolled)};
                Files.createFile(path,PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
                try (DataOutputStream output=new DataOutputStream(Files.newOutputStream(path,StandardOpenOption.WRITE))) {
                    for (String[] receipt : original) { for (String value : receipt) { output.writeUTF(value); } }
                }
            } else {
                require("after".equals(phase),"unknown phase"); require(Files.size(path)>0 && Files.size(path)<=2048,"saved receipt bound");
                try (DataInputStream input=new DataInputStream(Files.newInputStream(path))) {
                    for (int index=0;index<3;index++) { for (int field=0;field<4;field++) { original[index][field]=input.readUTF(); } }
                    require(input.read()==-1,"saved receipt suffix");
                }
            }
            same(client.activateRetentionGeneration(three,first,"java-first"),original[0]);
            same(client.activateRetentionGeneration(four,next,"java-next"),original[1]);
            same(client.rollbackRetentionGeneration(three,back,"java-back"),original[2]);
            try { client.activateRetentionGeneration(three,first.withLimits(first.limits().withDeadlineMillis(29999)),"java-first"); throw new AssertionError("limits drift accepted"); }
            catch (ApiException error) { expected(error,409,"CONFLICT"); }
        }
        System.out.println("RETENTION SWITCH JAVA " + phase + " PASS");
    }
}
