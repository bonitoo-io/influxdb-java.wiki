### Improved streaming query API

#### Is there a way to tell that all query chunks have arrived ?
Yes, there is __onComplete__ action that is invoked after successfully end of stream.
```java
influxDB.query(new Query("SELECT * FROM disk", "telegraf"), 10_000,
    queryResult -> {
        System.out.println("result = " + queryResult);
    }, 
    () -> {
        System.out.println("The query successfully finished.");
    });
```

#### Is there a way to tell the system to stop sending more chunks once I've found what I'm looking for ?
Yes, there is __onNext__ bi-consumer with capability to discontinue a streaming query.
```java
influxDB.query(new Query("SELECT * FROM disk", "telegraf"), 10_000, (cancellable, queryResult) -> {

    // found what I'm looking for ?
    if (foundRequest(queryResult)) {
        // yes => cancel query
        cancellable.cancel();
    }

    // no => process next result
    processResult(queryResult);
});
```

#### How to test?
1. Use prepared snapshot build or
2. Build snapshot from sources

##### Add dependency to Bonitoo.io snapshot
```xml
<dependency>
   <groupId>org.influxdb</groupId>
   <artifactId>influxdb-java</artifactId>
   <version>2.13.async-SNAPSHOT</version>
   <scope>test</scope>
</dependency>

<repositories>
   <repository>
      <id>bonitoo-snapshot</id>
      <name>Bonitoo.io snapshot repository</name>
      <url>https://apitea.com/nexus/content/repositories/bonitoo-snapshot/</url>
      <releases>
         <enabled>false</enabled>
      </releases>
      <snapshots>
         <enabled>true</enabled>
      </snapshots>
   </repository>
</repositories>
```
##### Build from sources
```bash
git clone -b async-query https://github.com/bonitoo-io/influxdb-java.git
cd influxdb-java/
mvn clean install -DskipTests
```

```xml
<dependency>
   <groupId>org.influxdb</groupId>
   <artifactId>influxdb-java</artifactId>
   <version>2.13-SNAPSHOT</version>
   <scope>test</scope>
</dependency>
```