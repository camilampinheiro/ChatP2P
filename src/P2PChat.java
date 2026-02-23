import java.io.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

public class P2PChat {
    private static final int DISCOVERY_PORT = 50000;
    private static final int DISCOVERY_INTERVAL_MS = 3000;
    private static final DateTimeFormatter TS = DateTimeFormatter.ofPattern("HH:mm:ss");

    private final String userName;
    private final int tcpPort;

    private final AtomicBoolean running = new AtomicBoolean(true);
    private ServerSocket serverSocket;

    private final ConcurrentHashMap<String, PeerConnection> connections = new ConcurrentHashMap<>();

    private final ConcurrentHashMap<String, DiscoveredPeer> discoveredPeers = new ConcurrentHashMap<>();

    private final CopyOnWriteArrayList<String> history = new CopyOnWriteArrayList<>();

    private final Set<String> seenMessageIds = ConcurrentHashMap.newKeySet();

    public P2PChat(String userName, int tcpPort) {
        this.userName = userName;
        this.tcpPort = tcpPort;
    }

    public void start() throws IOException {
        this.serverSocket = new ServerSocket(tcpPort);

        logSystem("Peer iniciado: " + userName + " (TCP " + tcpPort + ")");
        logSystem("Descoberta UDP ativa na porta " + DISCOVERY_PORT);
        logSystem("Digite /help para ver os comandos");

        new Thread(this::acceptLoop, "tcp-accept-loop").start();
        new Thread(this::discoveryReceiverLoop, "udp-discovery-receiver").start();
        new Thread(this::discoveryAnnouncerLoop, "udp-discovery-announcer").start();
        new Thread(this::inputLoop, "console-input").start();
    }

    public void shutdown() {
        if (!running.compareAndSet(true, false)) return;

        logSystem("Encerrando chat...");

        for (PeerConnection pc : connections.values()) {
            pc.close();
        }
        connections.clear();

        try {
            if (serverSocket != null && !serverSocket.isClosed()) {
                serverSocket.close();
            }
        } catch (IOException ignored) {
        }

        logSystem("Encerrado com segurança.");
    }

    private void inputLoop() {
        BufferedReader reader = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));

        while (running.get()) {
            try {
                String line = reader.readLine();
                if (line == null) continue;

                line = line.trim();
                if (line.isEmpty()) continue;

                if (line.startsWith("/")) {
                    handleCommand(line);
                } else {
                    sendChatMessage(line);
                }

            } catch (IOException e) {
                if (running.get()) {
                    logSystem("Erro ao ler entrada do usuário: " + e.getMessage());
                }
                break;
            }
        }
    }

    private void handleCommand(String line) {
        String[] parts = line.split("\\s+");

        switch (parts[0].toLowerCase()) {
            case "/help" -> printHelp();
            case "/peers" -> printPeers();
            case "/history" -> printHistory();

            case "/connect" -> {
                if (parts.length < 3) {
                    logSystem("Uso: /connect <ip> <porta>");
                    return;
                }
                String host = parts[1];
                int port;
                try {
                    port = Integer.parseInt(parts[2]);
                } catch (NumberFormatException e) {
                    logSystem("Porta inválida.");
                    return;
                }
                connectToPeer(host, port);
            }

            case "/quit" -> shutdown();

            default -> logSystem("Comando desconhecido. Use /help");
        }
    }

    private void printHelp() {
        System.out.println("""
            
            ===== COMANDOS =====
            /help -> mostrar comandos
            /peers -> listar peers descobertos e conectados
            /history -> mostrar histórico da sessão
            /connect IP PORTA -> conectar manualmente a um peer
            /quit -> sair
            
            Para enviar mensagem, apenas digite o texto e pressione Enter.
            """);
    }

    private void printPeers() {
        System.out.println("\n===== PEERS DESCOBERTOS (UDP) =====");
        if (discoveredPeers.isEmpty()) {
            System.out.println("(nenhum peer descoberto ainda)");
        } else {
            discoveredPeers.values().stream()
                    .sorted(Comparator.comparing(dp -> dp.userName))
                    .forEach(dp -> System.out.printf("- %s [%s:%d] %s%n",
                            dp.userName, dp.host, dp.tcpPort,
                            connections.containsKey(dp.peerId()) ? "(conectado)" : ""));
        }

        System.out.println("\n===== CONEXÕES TCP ATIVAS =====");
        if (connections.isEmpty()) {
            System.out.println("(nenhuma conexão ativa)");
        } else {
            connections.values().forEach(pc ->
                    System.out.printf("- %s [%s:%d]%n", pc.remoteUserName, pc.remoteHost, pc.remotePort));
        }
        System.out.println();
    }

    private void printHistory() {
        System.out.println("\n===== HISTÓRICO =====");
        if (history.isEmpty()) {
            System.out.println("(sem mensagens ainda)");
        } else {
            history.forEach(System.out::println);
        }
        System.out.println();
    }

    private void acceptLoop() {
        while (running.get()) {
            try {
                Socket socket = serverSocket.accept();
                socket.setTcpNoDelay(true);

                String incomingHost = socket.getInetAddress().getHostAddress();

                BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
                PrintWriter out = new PrintWriter(new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.UTF_8), true);

                String helloLine = in.readLine();
                HandshakeInfo remote = parseHello(helloLine);
                if (remote == null) {
                    logSystem("Conexão recebida com handshake inválido. Fechando.");
                    socket.close();
                    continue;
                }

                if (remote.tcpPort == this.tcpPort && remote.userName.equals(this.userName)) {
                    socket.close();
                    continue;
                }

                out.println(buildHello());

                String remotePeerId = remote.userName + "@" + remote.tcpPort;

                if (connections.containsKey(remotePeerId)) {
                    logSystem("Conexão duplicada com " + remotePeerId + " ignorada.");
                    socket.close();
                    continue;
                }

                PeerConnection pc = new PeerConnection(socket, in, out, remote.userName, incomingHost, remote.tcpPort);
                connections.put(remotePeerId, pc);

                logSystem("Peer conectado (entrada): " + remote.userName + " [" + incomingHost + ":" + remote.tcpPort + "]");
                new Thread(() -> readLoop(pc), "read-" + remotePeerId).start();

            } catch (SocketException e) {
                if (running.get()) logSystem("Servidor TCP encerrado: " + e.getMessage());
                break;
            } catch (IOException e) {
                if (running.get()) logSystem("Erro no acceptLoop: " + e.getMessage());
            }
        }
    }

    public void connectToPeer(String host, int port) {
        if (port == this.tcpPort && isLocalHost(host)) {
            logSystem("Você não pode se conectar a si mesmo.");
            return;
        }

        try {
            Socket socket = new Socket();
            socket.connect(new InetSocketAddress(host, port), 3000);
            socket.setTcpNoDelay(true);

            BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
            PrintWriter out = new PrintWriter(new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.UTF_8), true);

            out.println(buildHello());
            String helloLine = in.readLine();

            HandshakeInfo remote = parseHello(helloLine);
            if (remote == null) {
                logSystem("Peer respondeu handshake inválido.");
                socket.close();
                return;
            }

            String remotePeerId = remote.userName + "@" + remote.tcpPort;

            if (connections.containsKey(remotePeerId)) {
                logSystem("Já conectado a " + remotePeerId);
                socket.close();
                return;
            }

            PeerConnection pc = new PeerConnection(socket, in, out, remote.userName, host, remote.tcpPort);
            connections.put(remotePeerId, pc);

            logSystem("Conectado a " + remote.userName + " [" + host + ":" + remote.tcpPort + "]");
            new Thread(() -> readLoop(pc), "read-" + remotePeerId).start();

        } catch (IOException e) {
            logSystem("Falha ao conectar em " + host + ":" + port + " -> " + e.getMessage());
        }
    }

    private void sendChatMessage(String text) {
        String msgId = UUID.randomUUID().toString();
        String timestamp = now();

        String rendered = String.format("[%s] %s: %s", timestamp, userName, text);
        history.add(rendered);
        System.out.println(rendered);

        String wire = "MSG|" + escape(msgId) + "|" + escape(userName) + "|" + escape(timestamp) + "|" + escape(text);

        broadcast(wire, null);
        seenMessageIds.add(msgId);
    }

    private void broadcast(String wireMessage, PeerConnection except) {
        List<String> toRemove = new ArrayList<>();

        for (Map.Entry<String, PeerConnection> entry : connections.entrySet()) {
            PeerConnection pc = entry.getValue();
            if (pc == except) continue;

            boolean ok = pc.send(wireMessage);
            if (!ok) {
                toRemove.add(entry.getKey());
            }
        }

        for (String key : toRemove) {
            PeerConnection removed = connections.remove(key);
            if (removed != null) {
                removed.close();
                logSystem("Conexão removida (falha de envio): " + key);
            }
        }
    }

    private void readLoop(PeerConnection pc) {
        try {
            String line;
            while (running.get() && (line = pc.in.readLine()) != null) {
                handleIncomingWireMessage(pc, line);
            }
        } catch (IOException e) {
            if (running.get()) {
                logSystem("Conexão com " + pc.remoteUserName + " encerrada: " + e.getMessage());
            }
        } finally {
            removeConnection(pc);
        }
    }

    private void handleIncomingWireMessage(PeerConnection pc, String line) {
        String[] parts = splitWire(line, 5);
        if (parts.length < 5) return;
        if (!"MSG".equals(parts[0])) return;

        String msgId = unescape(parts[1]);
        String sender = unescape(parts[2]);
        String timestamp = unescape(parts[3]);
        String text = unescape(parts[4]);

        if (!seenMessageIds.add(msgId)) {
            return;
        }

        String rendered = String.format("[%s] %s: %s", timestamp, sender, text);
        history.add(rendered);
        System.out.println(rendered);
    }

    private void removeConnection(PeerConnection pc) {
        String remotePeerId = pc.remoteUserName + "@" + pc.remotePort;
        PeerConnection removed = connections.remove(remotePeerId);
        if (removed != null) {
            removed.close();
            logSystem("Desconectado de " + remotePeerId);
        }
    }

    private void discoveryAnnouncerLoop() {
        try (DatagramSocket socket = new DatagramSocket()) {
            socket.setBroadcast(true);

            while (running.get()) {
                String payload = "DISCOVER|" + escape(userName) + "|" + tcpPort;
                byte[] data = payload.getBytes(StandardCharsets.UTF_8);

                DatagramPacket packet = new DatagramPacket(
                        data, data.length,
                        InetAddress.getByName("255.255.255.255"),
                        DISCOVERY_PORT
                );

                socket.send(packet);
                Thread.sleep(DISCOVERY_INTERVAL_MS);
            }
        } catch (Exception e) {
            if (running.get()) logSystem("Erro no announcer UDP: " + e.getMessage());
        }
    }

    private void discoveryReceiverLoop() {
        DatagramSocket socket = null;
        try {
            socket = new DatagramSocket(null);
            socket.setReuseAddress(true);
            socket.bind(new InetSocketAddress("0.0.0.0", DISCOVERY_PORT));
            socket.setBroadcast(true);

            byte[] buffer = new byte[1024];

            while (running.get()) {
                DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
                socket.receive(packet);

                String message = new String(packet.getData(), packet.getOffset(), packet.getLength(), StandardCharsets.UTF_8);
                String[] parts = splitWire(message, 3);

                if (parts.length < 3) continue;
                if (!"DISCOVER".equals(parts[0])) continue;

                String peerUser = unescape(parts[1]);
                int peerPort;
                try {
                    peerPort = Integer.parseInt(parts[2]);
                } catch (NumberFormatException e) {
                    continue;
                }

                String host = packet.getAddress().getHostAddress();

                if (peerPort == this.tcpPort && isLocalAddress(packet.getAddress())) {
                    continue;
                }

                DiscoveredPeer dp = new DiscoveredPeer(peerUser, host, peerPort, System.currentTimeMillis());
                discoveredPeers.put(dp.peerId(), dp);

                if (!connections.containsKey(dp.peerId())) {
                    connectToPeer(host, peerPort);
                }

                cleanupOldDiscoveredPeers();
            }

        } catch (IOException e) {
            if (running.get()) logSystem("Erro no receiver UDP: " + e.getMessage());
        } finally {
            if (socket != null && !socket.isClosed()) {
                socket.close();
            }
        }
    }

    private void cleanupOldDiscoveredPeers() {
        long now = System.currentTimeMillis();
        long ttl = 15000;
        discoveredPeers.entrySet().removeIf(e -> (now - e.getValue().lastSeenMs) > ttl);
    }

    private String buildHello() {
        return "HELLO|" + escape(userName) + "|" + tcpPort;
    }

    private HandshakeInfo parseHello(String line) {
        if (line == null) return null;
        String[] parts = splitWire(line, 3);
        if (parts.length < 3 || !"HELLO".equals(parts[0])) return null;

        String name = unescape(parts[1]);
        int port;
        try {
            port = Integer.parseInt(parts[2]);
        } catch (NumberFormatException e) {
            return null;
        }

        return new HandshakeInfo(name, port);
    }

    private static String[] splitWire(String line, int maxParts) {
        return line.split("\\|", maxParts);
    }

    private static String escape(String s) {
        return s.replace("\\", "\\\\")
                .replace("|", "\\p")
                .replace("\n", "\\n");
    }

    private static String unescape(String s) {
        StringBuilder sb = new StringBuilder();
        boolean esc = false;
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (esc) {
                if (c == 'p') sb.append('|');
                else if (c == 'n') sb.append('\n');
                else sb.append(c);
                esc = false;
            } else {
                if (c == '\\') esc = true;
                else sb.append(c);
            }
        }
        if (esc) sb.append('\\');
        return sb.toString();
    }

    private static String now() {
        return LocalDateTime.now().format(TS);
    }

    private void logSystem(String msg) {
        String line = "[" + now() + "] [SYSTEM] " + msg;
        history.add(line);
        System.out.println(line);
    }

    private boolean isLocalHost(String host) {
        try {
            InetAddress addr = InetAddress.getByName(host);
            return isLocalAddress(addr);
        } catch (Exception e) {
            return false;
        }
    }

    private boolean isLocalAddress(InetAddress addr) {
        try {
            if (addr.isAnyLocalAddress() || addr.isLoopbackAddress()) return true;
            return NetworkInterface.getByInetAddress(addr) != null;
        } catch (SocketException e) {
            return false;
        }
    }

    private static class PeerConnection {
        private final Socket socket;
        private final BufferedReader in;
        private final PrintWriter out;
        private final String remoteUserName;
        private final String remoteHost;
        private final int remotePort;

        PeerConnection(Socket socket, BufferedReader in, PrintWriter out,
                       String remoteUserName, String remoteHost, int remotePort) {
            this.socket = socket;
            this.in = in;
            this.out = out;
            this.remoteUserName = remoteUserName;
            this.remoteHost = remoteHost;
            this.remotePort = remotePort;
        }

        boolean send(String msg) {
            try {
                out.println(msg);
                return !out.checkError();
            } catch (Exception e) {
                return false;
            }
        }

        void close() {
            try { socket.close(); } catch (IOException ignored) {}
        }
    }

    private record DiscoveredPeer(String userName, String host, int tcpPort, long lastSeenMs) {
        String peerId() { return userName + "@" + tcpPort; }
    }

    private record HandshakeInfo(String userName, int tcpPort) {}

    public static void main(String[] args) {
        try {
            BufferedReader reader = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));

            System.out.print("Digite o nome do usuário: ");
            String user = reader.readLine();
            if (user == null || user.trim().isEmpty()) {
                System.out.println("Nome inválido.");
                return;
            }
            user = user.trim();

            System.out.print("Digite a porta TCP para escutar (ex: 6001): ");
            String portLine = reader.readLine();
            int port = Integer.parseInt(portLine.trim());

            P2PChat chat = new P2PChat(user, port);

            Runtime.getRuntime().addShutdownHook(new Thread(chat::shutdown));

            chat.start();

        } catch (Exception e) {
            System.err.println("Erro ao iniciar chat: " + e.getMessage());
            e.printStackTrace();
        }
    }
}