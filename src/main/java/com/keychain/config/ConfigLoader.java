package com.keychain.config;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.*;
import java.util.logging.Logger;
import java.util.logging.Level;
import org.yaml.snakeyaml.Yaml;

/**
 * Loads ServerConfig from YAML files or environment variables.
 * Supports both single-instance and distributed modes.
 *
 * Usage:
 *   ServerConfig config = ConfigLoader.loadFromFile("config/distributed.yaml");
 *   ServerConfig config = ConfigLoader.loadFromEnv();
 *   ServerConfig config = ConfigLoader.loadFromArgs(args);
 */
public class ConfigLoader {
    private static final Logger logger = Logger.getLogger(ConfigLoader.class.getName());

    /**
     * Load configuration from YAML file.
     * Note: This is a simplified implementation using manual parsing.
     * For production, consider using a YAML library like SnakeYAML.
     */
    public static ServerConfig loadFromFile(String filePath) throws IOException {
        if (!Files.exists(Paths.get(filePath))) {
            throw new IOException("Configuration file not found: " + filePath);
        }

        String content = new String(Files.readAllBytes(Paths.get(filePath)));
        return parseYamlWithSnakeYAML(content);
    }

    /**
     * Load configuration from environment variables.
     * Expected environment variables:
     *   QUEUE_MODE: SINGLE_INSTANCE or DISTRIBUTED
     *   QUEUE_PORT: Server port (default: 50051)
     *   QUEUE_NODE_ID: Node ID for distributed mode
     *   QUEUE_CLUSTER_NAME: Cluster name for distributed mode
     *   QUEUE_DISCOVERY_MODE: STATIC, CONSUL, or KUBERNETES
     *   QUEUE_CLUSTER_NODES: Comma-separated list of node:port
     */
    public static ServerConfig loadFromEnv() {
        String modeStr = System.getenv().getOrDefault("QUEUE_MODE", "SINGLE_INSTANCE");
        QueueMode mode = QueueMode.valueOf(modeStr);

        int port = Integer.parseInt(System.getenv().getOrDefault("QUEUE_PORT", "50051"));
        String nodeId = System.getenv().get("QUEUE_NODE_ID");
        String clusterName = System.getenv().get("QUEUE_CLUSTER_NAME");
        String discoveryStr = System.getenv().getOrDefault("QUEUE_DISCOVERY_MODE", "STATIC");
        DiscoveryMode discoveryMode = DiscoveryMode.valueOf(discoveryStr);

        ServerConfig config = ServerConfig.builder(mode)
                .port(port)
                .nodeId(nodeId)
                .clusterName(clusterName)
                .discoveryMode(discoveryMode)
                .build();

        // Parse cluster nodes if provided
        String nodesStr = System.getenv().get("QUEUE_CLUSTER_NODES");
        if (nodesStr != null && !nodesStr.isEmpty()) {
            String[] nodePairs = nodesStr.split(",");
            for (String pair : nodePairs) {
                String[] parts = pair.trim().split(":");
                if (parts.length == 2) {
                    config.getClusterNodes().add(new NodeConfig("node-" + parts[0], parts[0], Integer.parseInt(parts[1])));
                }
            }
        }

        logger.info("Configuration loaded from environment variables: " + config);
        return config;
    }

    /**
     * Load configuration from command-line arguments.
     * Expected format:
     *   --mode=DISTRIBUTED
     *   --port=50051
     *   --node-id=node-1
     *   --config=config.yaml
     */
    public static ServerConfig loadFromArgs(String[] args) throws IOException {
        Map<String, String> argsMap = new HashMap<>();

        for (String arg : args) {
            if (arg.startsWith("--")) {
                String[] parts = arg.substring(2).split("=", 2);
                if (parts.length == 2) {
                    argsMap.put(parts[0], parts[1]);
                }
            }
        }

        // If config file is provided, load from file first
        if (argsMap.containsKey("config")) {
            ServerConfig config = loadFromFile(argsMap.get("config"));
            // Override with command-line arguments
            return applyArgOverrides(config, argsMap);
        }

        // Otherwise, build config from arguments
        String modeStr = argsMap.getOrDefault("mode", "SINGLE_INSTANCE");
        QueueMode mode = QueueMode.valueOf(modeStr);
        int port = Integer.parseInt(argsMap.getOrDefault("port", "50051"));
        String nodeId = argsMap.get("node-id");
        String clusterName = argsMap.get("cluster-name");

        ServerConfig config = ServerConfig.builder(mode)
                .port(port)
                .nodeId(nodeId)
                .clusterName(clusterName)
                .build();

        logger.info("Configuration loaded from command-line arguments: " + config);
        return config;
    }

    /**
     * Load default single-instance configuration.
     */
    public static ServerConfig loadDefault() {
        return ServerConfig.builder(QueueMode.SINGLE_INSTANCE)
                .port(50051)
                .build();
    }

    // ==================== YAML Parsing ====================

    /**
     * Parse YAML using SnakeYAML library.
     */
    @SuppressWarnings("unchecked")
    private static ServerConfig parseYamlWithSnakeYAML(String content) {
        ServerConfig config = new ServerConfig();

        try {
            Yaml yaml = new Yaml();
            Map<String, Object> root = yaml.load(content);
            logger.info("DEBUG: YAML root keys = " + (root != null ? root.keySet() : "null"));

            if (root == null) {
                logger.info("DEBUG: Root is null, returning default config");
                return config;
            }

            // Parse server section
            Map<String, Object> server = (Map<String, Object>) root.get("server");
            if (server != null) {
                String modeStr = (String) server.getOrDefault("mode", "SINGLE_INSTANCE");
                config.setMode(QueueMode.valueOf(modeStr));

                Object portObj = server.get("port");
                if (portObj != null) {
                    config.setPort(Integer.parseInt(portObj.toString()));
                }

                Object clusterNameObj = server.get("clusterName");
                if (clusterNameObj == null) {
                    // Try looking for discoveryMode to get clusterName from cluster section
                    logger.info("DEBUG: clusterName not in server section");
                }
                config.setClusterName((String) clusterNameObj);

                String discoveryStr = (String) server.getOrDefault("discoveryMode", "STATIC");
                config.setDiscoveryMode(DiscoveryMode.valueOf(discoveryStr));
                logger.info("DEBUG: Server config parsed - mode=" + config.getMode() + ", port=" + config.getPort());
            }

            // Parse cluster nodes - this is CRITICAL
            Map<String, Object> cluster = (Map<String, Object>) root.get("cluster");
            logger.info("DEBUG: cluster object = " + cluster);
            if (cluster != null) {
                logger.info("DEBUG: cluster keys = " + cluster.keySet());
                List<Map<String, Object>> nodeList = (List<Map<String, Object>>) cluster.get("nodes");
                logger.info("DEBUG: nodeList = " + nodeList);
                if (nodeList != null) {
                    logger.info("DEBUG: Found " + nodeList.size() + " cluster nodes in YAML");
                    for (Map<String, Object> nodeMap : nodeList) {
                        String nodeId = (String) nodeMap.get("id");
                        String host = (String) nodeMap.get("host");
                        int port = ((Number) nodeMap.get("port")).intValue();
                        String region = (String) nodeMap.get("region");

                        NodeConfig node = new NodeConfig(nodeId, host, port);
                        node.setRegion(region);
                        config.getClusterNodes().add(node);
                        logger.info("DEBUG: Added cluster node " + nodeId + " at " + host + ":" + port);
                    }
                } else {
                    logger.info("DEBUG: nodeList is null");
                }
            } else {
                logger.info("DEBUG: cluster section not found in root");
            }

            // Parse replication settings
            Map<String, Object> replication = (Map<String, Object>) root.get("replication");
            if (replication != null) {
                ReplicationConfig repConfig = new ReplicationConfig();
                Object enabledObj = replication.get("enabled");
                if (enabledObj != null) {
                    repConfig.setEnabled(Boolean.parseBoolean(enabledObj.toString()));
                }

                String modeStr = (String) replication.get("mode");
                if (modeStr != null) {
                    repConfig.setMode(ReplicationMode.valueOf(modeStr));
                }

                Object factorObj = replication.get("factor");
                if (factorObj != null) {
                    repConfig.setReplicationFactor(((Number) factorObj).intValue());
                }

                repConfig.setConflictResolution((String) replication.getOrDefault("conflictResolution", "LAST_WRITE_WINS"));
                Object lagObj = replication.get("replicationLagMs");
                if (lagObj != null) {
                    repConfig.setReplicationLagMs(((Number) lagObj).longValue());
                }

                config.setReplication(repConfig);
                logger.info("DEBUG: Replication parsed - enabled=" + repConfig.isEnabled() + ", mode=" + repConfig.getMode());
            }

            logger.info("Configuration loaded from YAML: " + config);
            return config;
        } catch (Exception e) {
            logger.log(Level.SEVERE, "Failed to parse YAML", e);
            throw new RuntimeException("Failed to parse YAML configuration", e);
        }
    }

    /**
     * Simple YAML parser for configuration files.
     * This is a basic implementation; for production, use SnakeYAML library.
     */
    private static ServerConfig parseYaml(String content) {
        ServerConfig config = new ServerConfig();

        Map<String, Object> root = parseYamlMap(content);
        Map<String, Object> server = getMap(root, "server");

        if (server != null) {
            String modeStr = (String) server.getOrDefault("mode", "SINGLE_INSTANCE");
            config.setMode(QueueMode.valueOf(modeStr));

            Object portObj = server.get("port");
            if (portObj != null) {
                config.setPort(Integer.parseInt(portObj.toString()));
            }

            config.setNodeId((String) server.get("nodeId"));
            config.setClusterName((String) server.get("clusterName"));

            String discoveryStr = (String) server.getOrDefault("discoveryMode", "STATIC");
            config.setDiscoveryMode(DiscoveryMode.valueOf(discoveryStr));
        }

        // Parse cluster nodes
        Map<String, Object> cluster = getMap(root, "cluster");
        logger.info("DEBUG: cluster map = " + cluster);
        if (cluster != null) {
            logger.info("DEBUG: cluster keys = " + cluster.keySet());
            List<Object> nodeList = getList(cluster, "nodes");
            logger.info("DEBUG: nodeList = " + nodeList);
            if (nodeList != null) {
                logger.info("DEBUG: Found " + nodeList.size() + " nodes");
                for (Object nodeObj : nodeList) {
                    logger.info("DEBUG: nodeObj type = " + nodeObj.getClass().getName() + ", value = " + nodeObj);
                    if (nodeObj instanceof Map) {
                        Map<String, Object> nodeMap = (Map<String, Object>) nodeObj;
                        NodeConfig node = new NodeConfig(
                                (String) nodeMap.get("id"),
                                (String) nodeMap.get("host"),
                                Integer.parseInt(nodeMap.get("port").toString())
                        );
                        node.setRegion((String) nodeMap.get("region"));
                        config.getClusterNodes().add(node);
                        logger.info("DEBUG: Added node " + node.getId());
                    }
                }
            } else {
                logger.info("DEBUG: nodeList is null");
            }
        } else {
            logger.info("DEBUG: cluster section not found");
        }

        // Parse replication settings
        Map<String, Object> replication = getMap(root, "replication");
        if (replication != null) {
            ReplicationConfig repConfig = new ReplicationConfig();
            Object enabledObj = replication.get("enabled");
            if (enabledObj != null) {
                repConfig.setEnabled(Boolean.parseBoolean(enabledObj.toString()));
            }

            String modeStr = (String) replication.get("mode");
            if (modeStr != null) {
                repConfig.setMode(ReplicationMode.valueOf(modeStr));
            }

            Object factorObj = replication.get("factor");
            if (factorObj != null) {
                repConfig.setReplicationFactor(Integer.parseInt(factorObj.toString()));
            }

            repConfig.setConflictResolution((String) replication.getOrDefault("conflictResolution", "LAST_WRITE_WINS"));
            config.setReplication(repConfig);
        }

        logger.info("Configuration loaded from YAML: " + config);
        return config;
    }

    /**
     * Basic YAML map parser (very simplified).
     */
    @SuppressWarnings("unchecked")
    private static Map<String, Object> parseYamlMap(String content) {
        Map<String, Object> result = new HashMap<>();
        String[] lines = content.split("\n");
        Stack<Object> stack = new Stack<>();
        Stack<Integer> indentStack = new Stack<>();
        Stack<String> listKeyStack = new Stack<>();  // Track keys that hold lists

        stack.push(result);
        indentStack.push(-1);
        listKeyStack.push(null);

        for (int i = 0; i < lines.length; i++) {
            String line = lines[i];
            String trimmed = line.trim();

            // Skip empty lines and comments
            if (trimmed.isEmpty() || trimmed.startsWith("#")) {
                continue;
            }

            int indent = line.length() - line.replaceFirst("^\\s+", "").length();

            // Pop stack if indent decreased
            while (indentStack.size() > 1 && indent <= indentStack.peek()) {
                stack.pop();
                indentStack.pop();
                listKeyStack.pop();
            }

            // Handle list items (- prefix)
            if (trimmed.startsWith("- ")) {
                Object current = stack.peek();
                if (!(current instanceof Map)) {
                    continue;
                }

                Map<String, Object> currentMap = (Map<String, Object>) current;
                String listKey = listKeyStack.peek();

                if (listKey == null) {
                    continue;
                }

                // Get or create list
                List<Object> list;
                if (currentMap.containsKey(listKey) && currentMap.get(listKey) instanceof List) {
                    list = (List<Object>) currentMap.get(listKey);
                } else {
                    list = new ArrayList<>();
                    currentMap.put(listKey, list);
                }

                // Create a map for this list item and collect its properties
                Map<String, Object> itemMap = new HashMap<>();
                list.add(itemMap);

                // Parse first property on same line as "-"
                String itemContent = trimmed.substring(2).trim();
                if (itemContent.contains(":")) {
                    String[] parts = itemContent.split(":", 2);
                    String key = parts[0].trim();
                    String value = parts.length > 1 ? parts[1].trim() : "";
                    if (!value.isEmpty()) {
                        itemMap.put(key, parseYamlValue(value));
                    }
                }

                // Look ahead for properties of this list item (indented more than "-")
                int listItemIndent = indent;
                for (int j = i + 1; j < lines.length; j++) {
                    String nextLine = lines[j];
                    String nextTrimmed = nextLine.trim();

                    if (nextTrimmed.isEmpty() || nextTrimmed.startsWith("#")) {
                        continue;
                    }

                    int nextIndent = nextLine.length() - nextLine.replaceFirst("^\\s+", "").length();

                    // Stop if we hit something at same or lower indent (not part of this item)
                    if (nextIndent <= listItemIndent && nextTrimmed.startsWith("- ")) {
                        break;
                    }
                    if (nextIndent <= listItemIndent && !nextTrimmed.startsWith("- ")) {
                        // Check if this is a sibling key (not part of list)
                        if (nextTrimmed.contains(":") && nextIndent < listItemIndent + 2) {
                            break;
                        }
                    }

                    // Parse properties of this list item
                    if (nextTrimmed.contains(":") && !nextTrimmed.startsWith("- ")) {
                        String[] parts = nextTrimmed.split(":", 2);
                        String key = parts[0].trim();
                        String value = parts.length > 1 ? parts[1].trim() : "";
                        if (!value.isEmpty()) {
                            itemMap.put(key, parseYamlValue(value));
                        }
                        i = j;  // Skip lines we just processed
                    } else {
                        break;
                    }
                }
                continue;
            }

            // Parse key: value
            if (trimmed.contains(":")) {
                String[] parts = trimmed.split(":", 2);
                String key = parts[0].trim();
                String value = parts.length > 1 ? parts[1].trim() : "";

                Object current = stack.peek();
                if (!(current instanceof Map)) {
                    continue;
                }

                Map<String, Object> currentMap = (Map<String, Object>) current;

                if (value.isEmpty()) {
                    // Check if this will be a list (look ahead for "-")
                    boolean isList = false;
                    for (int j = i + 1; j < lines.length && j < i + 5; j++) {
                        String nextLine = lines[j].trim();
                        if (nextLine.startsWith("- ")) {
                            isList = true;
                            break;
                        }
                        if (nextLine.isEmpty() || nextLine.startsWith("#")) {
                            continue;
                        }
                        // Stop looking if we hit a non-list key
                        int nextIndent = lines[j].length() - lines[j].replaceFirst("^\\s+", "").length();
                        if (nextIndent <= indent) {
                            break;
                        }
                    }

                    if (isList) {
                        // Don't create a map, just mark that we're expecting a list
                        stack.push(currentMap);  // Stay in current map
                        indentStack.push(indent);
                        listKeyStack.push(key);  // Mark this key as the list key
                    } else {
                        // Start a new nested map
                        Map<String, Object> nested = new HashMap<>();
                        currentMap.put(key, nested);
                        stack.push(nested);
                        indentStack.push(indent);
                        listKeyStack.push(null);
                    }
                } else {
                    // Simple key-value pair
                    currentMap.put(key, parseYamlValue(value));
                }
            }
        }

        return result;
    }

    /**
     * Parse YAML value (handles strings, numbers, booleans).
     */
    private static Object parseYamlValue(String value) {
        if (value.equalsIgnoreCase("true")) return true;
        if (value.equalsIgnoreCase("false")) return false;

        try {
            if (value.contains(".")) {
                return Double.parseDouble(value);
            }
            return Integer.parseInt(value);
        } catch (NumberFormatException e) {
            return value;
        }
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> getMap(Map<String, Object> map, String key) {
        Object obj = map.get(key);
        if (obj instanceof Map) {
            return (Map<String, Object>) obj;
        }
        return null;
    }

    @SuppressWarnings("unchecked")
    private static List<Object> getList(Map<String, Object> map, String key) {
        Object obj = map.get(key);
        if (obj instanceof List) {
            return (List<Object>) obj;
        }
        return null;
    }

    private static ServerConfig applyArgOverrides(ServerConfig config, Map<String, String> args) {
        if (args.containsKey("port")) {
            config.setPort(Integer.parseInt(args.get("port")));
        }
        if (args.containsKey("node-id")) {
            config.setNodeId(args.get("node-id"));
        }
        if (args.containsKey("mode")) {
            config.setMode(QueueMode.valueOf(args.get("mode")));
        }

        return config;
    }
}
