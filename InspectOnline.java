import com.google.protobuf.ByteString;
import io.cengyan.distributed.DistributedCatalog;
import io.cengyan.distributed.EntityCodec;
import io.cengyan.distributed.StorageGateway;
import io.cengyan.protocol.proto.ClusterProtocol.*;
import java.net.InetSocketAddress;
import java.util.List;

public class InspectOnline {
    public static void main(String[] args) throws Exception {
        StorageGateway storage = new StorageGateway("cengyan-e20a0eed", List.of(
                new InetSocketAddress("10.64.154.34", 19701), new InetSocketAddress("10.64.154.15", 19701), new InetSocketAddress("10.64.154.37", 19701)));
        try {
            GraphDefinition graph = new DistributedCatalog(storage).graph("ys_relationship_v20261123");
            for (String text : args) {
                Value id = Value.newBuilder().setStringValue(text).build();
                int part = EntityCodec.part(true, id, graph);
                System.out.println("vertex=" + text + " part=" + part);
                ByteString directoryKey = EntityCodec.directoryKey(id, graph);
                for (int candidate = 0; candidate < graph.getPartitions(); candidate++) {
                    ByteString raw = storage.get(graph.getId(), candidate, directoryKey);
                    if (raw != null) System.out.println(" directoryFoundPart=" + candidate + " bytes=" + raw.size());
                }
                for (TypeDefinition edgeType : graph.getTypesList()) if (!edgeType.getNode()) {
                    for (boolean out : List.of(true, false)) {
                        ByteString prefix = EntityCodec.adjacencyPrefix(out, edgeType.getName(), id, graph);
                        ScanPage page = storage.scan(graph.getId(), part, prefix, ByteString.EMPTY, 100);
                        for (KeyValue row : page.getEntriesList()) {
                            VersionedCell cell = VersionedCell.parseFrom(row.getValue());
                            for (CellVersion version : cell.getVersionsList()) if (!version.getDeleted() && !version.getValue().isEmpty()) {
                                Entity adj = Entity.parseFrom(version.getValue());
                                ByteString edgeBytes = storage.get(graph.getId(), EntityCodec.part(false, adj.getId(), graph), EntityCodec.key(false, edgeType.getName(), adj.getId(), graph));
                                if (edgeBytes == null) { System.out.println(" edge=" + adj.getId() + " raw=NULL"); continue; }
                                VersionedCell edgeCell = VersionedCell.parseFrom(edgeBytes);
                                for (CellVersion edgeVersion : edgeCell.getVersionsList()) if (!edgeVersion.getDeleted() && !edgeVersion.getValue().isEmpty()) {
                                    Entity edge = Entity.parseFrom(edgeVersion.getValue());
                                    System.out.println(" " + (out ? "out" : "in") + " edge=" + EntityCodec.object(edge.getId()) + " src=" + EntityCodec.object(edge.getSource()) + " dst=" + EntityCodec.object(edge.getTarget()));
                                }
                            }
                        }
                    }
                }
            }
        } finally { storage.close(); }
    }
}
