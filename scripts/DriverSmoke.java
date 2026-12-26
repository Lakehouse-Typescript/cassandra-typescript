import com.datastax.driver.core.Cluster;
import com.datastax.driver.core.PreparedStatement;
import com.datastax.driver.core.ProtocolVersion;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.Session;
import com.datastax.driver.core.SimpleStatement;

class DriverSmoke {
    public static void main(String[] args) {
        try (Cluster cluster = Cluster.builder()
                .addContactPoint("127.0.0.1")
                .withPort(Integer.parseInt(args[0]))
                .withProtocolVersion(ProtocolVersion.V4)
                .build();
             Session session = cluster.connect()) {
            session.execute("CREATE KEYSPACE smoke WITH replication = {'class':'SimpleStrategy','replication_factor':1}");
            session.execute("CREATE TABLE smoke.messages (channel text, seq int, body text, PRIMARY KEY (channel,seq))");
            PreparedStatement insert = session.prepare("INSERT INTO smoke.messages (channel,seq,body) VALUES (?,?,?)");
            for (int i = 0; i < 9; i++) {
                session.execute(insert.bind("orders", i, "item-" + i));
            }
            int count = 0;
            for (Row row : session.execute(new SimpleStatement(
                    "SELECT * FROM smoke.messages WHERE channel='orders'").setFetchSize(2))) {
                if (!row.getString("body").equals("item-" + count++)) throw new AssertionError(row);
            }
            if (count != 9) throw new AssertionError(count);
            if (cluster.getMetadata().getKeyspace("smoke").getTable("messages") == null)
                throw new AssertionError("Missing table metadata");
            System.out.println("Java driver passed");
        }
    }
}
