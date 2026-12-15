package io.cogniviumdb;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.math.BigInteger;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
public final class EncryptedRetentionLiveTest {
    private EncryptedRetentionLiveTest() {}
    private static void require(boolean ok) { if (!ok) throw new AssertionError("encrypted Retention SDK contract"); }
    private static CogniviumClient client(String base,String token) throws ClientException {return new CogniviumClient(ClientConfig.builder(base,token).allowInsecureLoopback(true).requestTimeoutMillis(5000).build());}
    public static void main(String[] args) throws Exception {
        require(args.length==3);String phase=args[0],base=args[1];Path path=Paths.get(args[2]);require("before".equals(phase)||"after".equals(phase));
        RetentionRegisterRequest request=new RetentionRegisterRequest("retention.paged","{\"version\":1}");
        if ("before".equals(phase)) for(String token:new String[]{"read-only-key","tenant-admin"}) try(CogniviumClient denied=client(base,token)) {
            try {denied.registerRetentionGeneration(request,"encrypted-java-denied");throw new AssertionError("authorization bypass");}
            catch(ApiException error) {require(error.getStatus()==403);}
        }
        try(CogniviumClient client=client(base,"retention-admin")) {
            RetentionWriteResponse registered=client.registerRetentionGeneration(request,"encrypted-java-register");
            RetentionBuildRequest build=RetentionBuildRequest.defaults().withDeadlineMillis(30000);
            if("before".equals(phase)) try {client.buildRetentionGeneration(registered.generation(),build.withMaximumMetadataOperations(BigInteger.ONE),"encrypted-java-build");throw new AssertionError("physical cap bypass");}
            catch(ApiException error) {RetentionBuildProgress progress=error.retentionBuildProgress();require("IO_OPERATION_LIMIT".equals(error.getCode())&&progress!=null&&progress.io()!=null&&BigInteger.ONE.equals(progress.io().metadataOperations()));}
            RetentionWriteResponse ready=client.buildRetentionGeneration(registered.generation(),build,"encrypted-java-build");
            RetentionWriteResponse[] receipts={registered,ready};
            if("before".equals(phase)) try(DataOutputStream out=new DataOutputStream(Files.newOutputStream(path))) {
                for(RetentionWriteResponse item:receipts) {out.writeUTF(item.generation().toString());out.writeUTF(item.commitSeq().toString());out.writeUTF(item.traceId());out.writeUTF(item.state().wireValue());}
            } else try(DataInputStream in=new DataInputStream(Files.newInputStream(path))) {
                for(RetentionWriteResponse item:receipts) require(in.readUTF().equals(item.generation().toString())&&in.readUTF().equals(item.commitSeq().toString())&&in.readUTF().equals(item.traceId())&&in.readUTF().equals(item.state().wireValue())&&item.idempotentReplay());
                require(in.read()==-1);
            }
        }
        System.out.println("ENCRYPTED RETENTION Java "+phase+" PASS");
    }
}
