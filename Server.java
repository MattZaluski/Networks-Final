import java.io.*;
import java.net.*;
import java.nio.file.*;
import java.util.*;

public class Server {
    public static void main(String[] args) {
        try (ServerSocket server = new ServerSocket(12000)) {
            System.out.println("Server ready on port 12000");
            try (Socket socket = server.accept();
                 DataInputStream in = new DataInputStream(socket.getInputStream());
                 DataOutputStream out = new DataOutputStream(socket.getOutputStream())) {
                if (!in.readUTF().equals("rdy")) return;
                out.writeUTF("rdy");
                String filename = in.readUTF();
                Path shared = Paths.get("shared").toAbsolutePath().normalize();
                Path file = shared.resolve(filename).normalize();
                if (!file.startsWith(shared) || !Files.isRegularFile(file)) {
                    out.writeUTF("ERROR: File not found");
                    return;
                }
                out.writeUTF(file.getFileName().toString());
                int requested = in.readInt();
                int chunks = Math.max(100, requested);
                out.writeInt(chunks);
                if (!in.readUTF().equals("rdyD")) return;
                byte[] data = Files.readAllBytes(file);
                List<Integer> order = new ArrayList<>();
                for (int i = 0; i < chunks; i++) order.add(i);
                Collections.shuffle(order);
                for (int position = 0; position < order.size(); position++) {
                    int index = order.get(position);
                    int start = (int) ((long) index * data.length / chunks);
                    int end = (int) ((long) (index + 1) * data.length / chunks);
                    out.writeInt(index);               // chunk index
                    out.writeInt(end - start);         // chunk size
                    out.write(data, start, end - start); // chunk bytes
                    out.flush();
                    System.out.println("Sent chunk " + index + " (" + (end - start) + " bytes)");
                    if (position < order.size() - 1 && !in.readUTF().equals("next")) return;
                }
                System.out.println("Client: " + in.readUTF());
            }
        } catch (IOException e) {
            System.out.println("Server error: " + e.getMessage());
        }
    }
}
