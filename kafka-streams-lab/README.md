# kafka-streams-lab

Projet du TP « Introduction to Kafka Streams – Stateless Stream Processing ».

## Prérequis
- Windows 10/11
- JDK 17
- Apache Kafka 3.9.1 (distribution binaire Scala 2.13)
- Maven 3.9.x
- Port Kafka local : 9092

## Exécution
Les commandes complètes sont dans les instructions du TP fournies dans la conversation.
Depuis PowerShell, dans le dossier du projet :
```powershell
mvn clean compile
mvn exec:java
```

Topics requis :
- `orders` : 3 partitions, réplication 1
- `processed-orders` : 3 partitions, réplication 1

Application ID : `orders-app`
Input : `orders`
Output : `processed-orders`
Offset initial : `earliest`

Le flux conserve les commandes de quantité >= 2, met le nom du produit en majuscules,
calcule quantité × prix unitaire, puis publie le nom du produit comme clé et le montant
total comme valeur.
