import io.cengyan.distributed.*;
import io.cengyan.protocol.proto.ClusterProtocol.*;
import java.net.*;
import java.util.*;
public class InspectGroup {
 public static void main(String[] a)throws Exception {
  StorageGateway s=new StorageGateway("cengyan-e20a0eed", List.of(new InetSocketAddress("10.64.154.34",19701),new InetSocketAddress("10.64.154.15",19701),new InetSocketAddress("10.64.154.37",19701)));
  try { for(int p: new int[]{62,23,16,13}) { var b=s.get(0,0,StorageGateway.groupKey(1,p)); System.out.println("part="+p+" bytes="+(b==null?null:b.size())); if(b!=null) System.out.println(DataGroupSpec.parseFrom(b)); } } finally { s.close(); }
 }
}
