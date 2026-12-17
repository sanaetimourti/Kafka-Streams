
package com.enet.kafka;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.KStream;

import java.util.Properties;

public class App {

    public static void main(String[] args) {

        // Configuration Kafka Streams
        Properties props = new Properties();

        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "orders-app");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG,
                Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG,
                Serdes.String().getClass());
        props.put("auto.offset.reset", "earliest");

        // Construction du flux
        StreamsBuilder builder = new StreamsBuilder();

        KStream<String, String> orders = builder.stream("orders");

        // Afficher les commandes reçues
        orders.peek((key, value) ->
                System.out.println("Commande reçue : Key = "
                        + key + ", Value = " + value)
        );

        // Filtrer les commandes dont la quantité est >= 2
        KStream<String, String> filteredOrders = orders.filter(
                (key, value) -> {
                    try {
                        String[] fields = value.split(",");

                        if (fields.length != 3) {
                            return false;
                        }

                        int quantity = Integer.parseInt(fields[1].trim());
                        return quantity >= 2;

                    } catch (NumberFormatException e) {
                        return false;
                    }
                }
        );

        // Mettre le produit en majuscules et calculer le montant total
        KStream<String, String> transformedOrders =
                filteredOrders.mapValues(value -> {

                    String[] fields = value.split(",");

                    String product = fields[0].trim().toUpperCase();
                    int quantity = Integer.parseInt(fields[1].trim());
                    double unitPrice = Double.parseDouble(fields[2].trim());

                    double total = quantity * unitPrice;

                    return product + "," + quantity + "," + total;
                });

        // Remplacer la clé par le nom du produit
        // et la valeur par le montant total
        KStream<String, String> processedOrders =
                transformedOrders.map((key, value) -> {

                    String[] fields = value.split(",");

                    String product = fields[0];
                    String total = fields[2];

                    return KeyValue.pair(product, total);
                });

        // Afficher les résultats
        processedOrders.peek((key, value) ->
                System.out.println("Commande traitée : Key = "
                        + key + ", Value = " + value)
        );

        // Envoyer les résultats dans processed-orders
        processedOrders.to("processed-orders");

        // Démarrer Kafka Streams
        KafkaStreams streams =
                new KafkaStreams(builder.build(), props);

        Runtime.getRuntime().addShutdownHook(
                new Thread(streams::close)
        );

        streams.start();

        System.out.println("Kafka Streams démarre...");
    }
}
