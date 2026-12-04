import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

// Stage 4 tracker. Splits one file into 10KB chunk files, then gives each
// connecting peer an almost equal random share. The share is sent with the
// Stage 3 protocol. After the peer sends "close", the tracker writes one int:
// the total number of chunks in the file. The peer needs that to know when
// the ring has the whole file, which Stage 3 does not say.
public class Tracker {
    static final int CHUNK_SIZE = 10 * 1024;
    static final int MIN_CHUNKS = 250;

    private final File sourceFile;
    private final int peerCount;
    private final File chunkDir = new File("tracker_chunks");
    private int totalChunks;
    private final List<Integer> shuffled = new ArrayList<>();
    private int cursor = 0;
    private int peersServed = 0;
    private final Object assignLock = new Object();

    Tracker(File sourceFile, int peerCount) {
        this.sourceFile = sourceFile;
        this.peerCount = peerCount;
    }

    private void splitFile() throws IOException {
        resetDir(chunkDir);
        byte[] fileData;
        try (FileInputStream in = new FileInputStream(sourceFile)) {
            fileData = in.readAllBytes();
        }
        if (fileData.length == 0) {
            throw new IOException("file is empty");
        }

        totalChunks = (fileData.length + CHUNK_SIZE - 1) / CHUNK_SIZE;
        for (int i = 0; i < totalChunks; i++) {
            int start = i * CHUNK_SIZE;
            int length = Math.min(CHUNK_SIZE, fileData.length - start);
            try (FileOutputStream out = new FileOutputStream(chunkFile(i))) {
                out.write(fileData, start, length);
            }
            shuffled.add(i);
        }
        Collections.shuffle(shuffled);

        System.out.println(
            "Split " + sourceFile.getName() + " (" + fileData.length +
            " bytes) into " + totalChunks + " chunk files of up to " +
            CHUNK_SIZE + " bytes in " + chunkDir.getAbsolutePath()
        );
        if (totalChunks < MIN_CHUNKS) {
            System.out.println(
                "WARNING: the assignment requires a file of at least " +
                MIN_CHUNKS + " chunks"
            );
        }
    }

    private File chunkFile(int id) {
        return new File(chunkDir, "chunk_" + id);
    }

    // Next peer gets the next slice of the shuffled ids. Sizes differ by at
    // most one (for example 50 and 50, or 51 and 50).
    private List<Integer> assignChunks() {
        synchronized (assignLock) {
            if (peersServed >= peerCount) {
                return null;
            }
            int base = totalChunks / peerCount;
            int extra = totalChunks % peerCount;
            int count = base + (peersServed < extra ? 1 : 0);
            List<Integer> ids = new ArrayList<>();
            for (int i = 0; i < count; i++) {
                ids.add(shuffled.get(cursor++));
            }
            peersServed++;

            List<Integer> sorted = new ArrayList<>(ids);
            Collections.sort(sorted);
            String line = sorted.toString();
            System.out.println(
                Thread.currentThread().getName() + ": assigned " +
                ids.size() + " chunks " + line
            );
            try {
                Files.writeString(
                    new File(chunkDir, "distribution.txt").toPath(),
                    line + System.lineSeparator(),
                    StandardOpenOption.CREATE,
                    StandardOpenOption.APPEND
                );
            } catch (IOException e) {
                e.printStackTrace();
            }
            if (peersServed == peerCount) {
                System.out.println(
                    "Distributed all " + totalChunks + " chunks across " +
                    peerCount + " peers"
                );
            }
            Collections.shuffle(ids);
            return ids;
        }
    }

    private void handle(Socket socket) throws IOException {
        socket.setTcpNoDelay(true);
        DataInputStream input = new DataInputStream(socket.getInputStream());
        DataOutputStream output = new DataOutputStream(socket.getOutputStream());
        System.out.println(
            Thread.currentThread().getName() + ": connected to " +
            socket.getRemoteSocketAddress()
        );

        // Stage 3: rdy, file name, "# of chunks", rdyD, then chunks.
        if (!input.readUTF().equals("rdy")) {
            return;
        }
        output.writeUTF("rdy");
        output.flush();

        String requested = new File(input.readUTF()).getName();
        if (!requested.equals(sourceFile.getName())) {
            System.out.println("Requested file not found: " + requested);
            output.writeUTF("ERROR: File not found: " + requested);
            output.flush();
            return;
        }
        output.writeUTF(requested);
        output.flush();

        if (!input.readUTF().equals("# of chunks")) {
            return;
        }

        List<Integer> ids = assignChunks();
        if (ids == null) {
            System.out.println("No chunks left for this peer");
            ids = new ArrayList<>();
        }
        // Share count, then the full-file total. The peer also accepts
        // these two ints in the other order.
        output.writeInt(ids.size());
        output.writeInt(totalChunks);
        output.flush();

        if (!input.readUTF().equals("rdyD")) {
            return;
        }

        for (int n = 0; n < ids.size(); n++) {
            int index = ids.get(n);
            byte[] data = Files.readAllBytes(chunkFile(index).toPath());
            output.writeInt(index);
            output.writeInt(data.length);
            output.write(data);
            output.flush();
            System.out.println(
                Thread.currentThread().getName() + ": sent chunk " + index +
                " (" + data.length + " bytes)"
            );
            if (n < ids.size() - 1) {
                if (!input.readUTF().equals("next")) {
                    return;
                }
            }
        }

        if (input.readUTF().equals("close")) {
            System.out.println(
                Thread.currentThread().getName() +
                ": peer sent close. Total chunks = " + totalChunks
            );
        }
    }

    private void serve(int port) throws IOException {
        ServerSocket serverSocket = new ServerSocket();
        serverSocket.setReuseAddress(true);
        serverSocket.bind(new InetSocketAddress(port));
        System.out.println("The tracker is ready to receive on port " + port);
        System.out.println("Waiting for " + peerCount + " peers");

        int connectionNumber = 0;
        while (true) {
            Socket socket = serverSocket.accept();
            connectionNumber++;
            Thread worker = new Thread(() -> {
                try {
                    handle(socket);
                } catch (Exception e) {
                    e.printStackTrace();
                } finally {
                    try {
                        socket.close();
                    } catch (IOException ignored) {
                    }
                }
            }, "tracker-thread-" + connectionNumber);
            worker.start();
        }
    }

    private static void resetDir(File dir) {
        if (dir.exists()) {
            File[] files = dir.listFiles();
            if (files != null) {
                for (File file : files) {
                    if (file.isDirectory()) {
                        resetDir(file);
                    }
                    file.delete();
                }
            }
        }
        dir.mkdirs();
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 2) {
            System.out.println("Usage: java Tracker <port> <file> [peerCount]");
            System.out.println("peerCount defaults to 5.");
            return;
        }
        int port = Integer.parseInt(args[0]);
        File source = new File(args[1]);
        int peerCount = args.length >= 3 ? Integer.parseInt(args[2]) : 5;
        if (!source.isFile()) {
            System.out.println("File not found: " + source.getPath());
            return;
        }
        if (peerCount < 1) {
            System.out.println("peerCount must be at least 1");
            return;
        }

        Tracker tracker = new Tracker(source, peerCount);
        tracker.splitFile();
        tracker.serve(port);
    }
}
