## 1. Architecture du projet
```
TP5-kafka-streams/
├── pom.xml
├── docker-compose.yml
├── README.md
└── src/main/
    ├── java/ma/dimba/
    │   ├── common/
    │   │   └── JsonSerde.java              
    │   ├── exercice1/
    │   │   └── TextCleaningApp.java        # nettoyage et validation de texte
    │   ├── exercice2/
    │   │   ├── WeatherReading.java         # relevé météo
    │   │   ├── WeatherStats.java           # agrégat (moyenne)
    │   │   └── WeatherAnalysisApp.java     #topologie Kafka Streams
    │   └── exercice3/
    │       ├── producer/
    │       │   ├── ClickProducerApp.java       
    │       │   ├── ClickController.java        # page web + endpoint POST /click
    │       │   └── KafkaProducerConfig.java     # config KafkaTemplate
    │       ├── streams/
    │       │   └── ClickCountStreamsApp.java   # Ex3 partie 2 : comptage Kafka Streams
    │       └── rest/
    │           ├── ClickCountRestApp.java      # Ex3 partie 3 : app Spring Boot (port 8082)
    │           ├── ClickCountListener.java     # @KafkaListener sur click-counts
    │           ├── ClickCountController.java   # GET /clicks/count
    │           └── KafkaConsumerConfig.java
    └── resources/
        ├── application.yml
        └── templates/index.html            # page web avec le bouton "Cliquez ici"
```

Chaque exercice est **indépendant** : il possède ses propres topics Kafka et sa propre application (ou son propre groupe d'applications pour l'exercice 3).

---
## 3. Démarrage de Kafka

```bash
docker compose up -d
```

Cela démarre Zookeeper et un broker Kafka accessible sur `localhost:9092`.

Pour exécuter les commandes `kafka-topics.sh` / `kafka-console-producer.sh` / `kafka-console-consumer.sh` citées ci-dessous, on peut soit :

- les lancer depuis une distribution Kafka installée localement, soit
- les lancer **dans le conteneur** du broker :
  ```bash
  docker exec -it brokerkafka /bin/bash
  cd /opt/kafka/bin   # ou /usr/bin selon l'image
  ```

---

## Exercice 1 : Nettoyage et validation de messages texte

### Création des topics

```bash
kafka-topics.sh --create --topic text-input        --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
kafka-topics.sh --create --topic text-clean         --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
kafka-topics.sh --create --topic text-dead-letter   --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
```



##  Exercice 2 : Analyse de données météorologiques

### Création des topics

```bash
kafka-topics.sh --create --topic weather-data     --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
kafka-topics.sh --create --topic station-averages --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
```



### Lancer l'application

```bash
mvn compile exec:java -Dexec.mainClass="ma.dimba.exercice2.WeatherAnalysisApp"
```

### Tester

```bash
kafka-console-producer.sh --topic weather-data --bootstrap-server localhost:9092
```



```bash
kafka-console-consumer.sh --topic station-averages --from-beginning --bootstrap-server localhost:9092
```




## Comptage de clics avec Kafka Streams et Spring Boot


### Création des topics

```bash
kafka-topics.sh --create --topic clicks       --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
kafka-topics.sh --create --topic click-counts --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
```

### Lancer les 3 applications (dans 3 terminaux séparés)

```bash
# 1) Producteur web
mvn spring-boot:run -Dspring-boot.run.main-class="ma.dimba.exercice3.producer.ClickProducerApp"

# 2) Traitement Kafka Streams
mvn compile exec:java -Dexec.mainClass="ma.dimba.exercice3.streams.ClickCountStreamsApp"

# 3) API REST
mvn spring-boot:run -Dspring-boot.run.main-class="ma.dimba.exercice3.rest.ClickCountRestApp"
```

### Scénario de test

1. Ouvrir `http://localhost:8081` et cliquer plusieurs fois sur le bouton.
2. Consulter les résultats :
   ```bash
   curl http://localhost:8082/clicks/count
   ```
   Exemple de réponse (total + détail par utilisateur) :
   ```json
   {
     "totalClicks": 15,
     "user1": 10,
     "user2": 5
   }
   ```

---
