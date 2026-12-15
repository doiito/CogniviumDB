package io.cogniviumdb;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.math.BigInteger;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermissions;

/** Actual typed SDK against the daemon; saved receipts contain no credentials. */
public final class RetentionWriteLiveTest {
    private RetentionWriteLiveTest() {}
    private static void require(boolean value, String message) { if (!value) { throw new AssertionError(message); } }
    private static CogniviumClient client(String base, String token) throws ClientException {
        return new CogniviumClient(ClientConfig.builder(base,token).allowInsecureLoopback(true).requestTimeoutMillis(5000).build());
    }
    public static void main(String[] arguments) throws Exception {
        require(arguments.length==3,"phase/base/receipts required");
        String phase=arguments[0], base=arguments[1]; Path path=Paths.get(arguments[2]);
        BigInteger generation=BigInteger.valueOf(2);
        RetentionRegisterRequest register=new RetentionRegisterRequest("retention.paged","{\"version\":1}");
        RetentionFailRequest fail=new RetentionFailRequest("BUILD_FAILED");
        String[][] original=new String[3][4];
        try (CogniviumClient client=client(base,"native-manager")) {
            if ("before".equals(phase)) {
                for (String token : new String[] {"read-key","tenant-manager"}) {
                    try (CogniviumClient denied=client(base,token)) {
                        try { denied.registerRetentionGeneration(register,"java-denied"); throw new AssertionError("authorization bypass"); }
                        catch (ApiException error) { require(error.getStatus()==403 && "FORBIDDEN".equals(error.getCode()) && !error.isRetryable(),"authorization failure"); }
                    }
                }
                RetentionWriteResponse building=client.registerRetentionGeneration(register,"java-register");
                require(generation.equals(building.generation()) && BigInteger.valueOf(5).equals(building.commitSeq()),"registered identity");
                try {
                    client.buildRetentionGeneration(generation,RetentionBuildRequest.defaults().withMaximumMetadataOperations(BigInteger.ONE),"java-bounded");
                    throw new AssertionError("physical budget bypass");
                } catch (ApiException error) {
                    RetentionBuildProgress progress=error.retentionBuildProgress();
                    require("IO_OPERATION_LIMIT".equals(error.getCode()) && progress!=null && progress.io()!=null
                            && BigInteger.ONE.equals(progress.io().metadataOperations()),"physical progress");
                }
                RetentionWriteResponse ready=client.buildRetentionGeneration(generation,null,"java-build");
                RetentionWriteResponse failed=client.failRetentionGeneration(generation,fail,"java-fail");
                require(BigInteger.valueOf(6).equals(ready.commitSeq()) && BigInteger.valueOf(7).equals(failed.commitSeq()),"original commits");
                RetentionWriteResponse[] receipts={building,ready,failed};
                Files.createFile(path,PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
                try (DataOutputStream output=new DataOutputStream(Files.newOutputStream(path,StandardOpenOption.WRITE))) {
                    for (int index=0;index<3;index++) {
                        RetentionWriteResponse receipt=receipts[index];
                        original[index]=new String[] {receipt.generation().toString(),receipt.commitSeq().toString(),receipt.traceId(),receipt.state().wireValue()};
                        for (String value : original[index]) { output.writeUTF(value); }
                    }
                }
            } else {
                require("after".equals(phase),"unknown phase");
                require(Files.size(path)>0 && Files.size(path)<=2048,"saved receipts bound");
                try (DataInputStream input=new DataInputStream(Files.newInputStream(path))) {
                    for (int index=0;index<3;index++) { for (int field=0;field<4;field++) { original[index][field]=input.readUTF(); } }
                    require(input.read()==-1,"unexpected saved receipt suffix");
                }
            }
            RetentionWriteResponse[] receipts={client.registerRetentionGeneration(register,"java-register"),
                    client.buildRetentionGeneration(generation,null,"java-build"),client.failRetentionGeneration(generation,fail,"java-fail")};
            for (int index=0;index<3;index++) {
                RetentionWriteResponse receipt=receipts[index]; String[] expected=original[index];
                require(expected[0].equals(receipt.generation().toString()) && expected[1].equals(receipt.commitSeq().toString())
                        && expected[2].equals(receipt.traceId()) && expected[3].equals(receipt.state().wireValue())
                        && receipt.idempotentReplay(),"original operation receipt changed after state transition/restart");
            }
        }
        System.out.println("RETENTION MANAGEMENT JAVA " + phase + " PASS");
    }
}
