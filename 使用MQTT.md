## 1. Maven添加依赖
```xml
<dependencys>
    <dependency>
        <groupId>io.github.wendy512</groupId>
        <artifactId>stream-core</artifactId>
        <version>1.0.0</version>
    </dependency>
    <dependency>
        <groupId>io.github.wendy512</groupId>
        <artifactId>stream-mqtt</artifactId>
        <version>1.0.0</version>
    </dependency>
</dependencys>
```

## 2. 配置

在SpringBoot Yaml中配置参数

```yaml
stream:
  # 数据通道
  channel:
    # 接受通道名称
    sourceQueue:
      # 通道类型，目前支持：memory
      type: memory
      # 队列容量
      capacity: 20000
    # 发送通道名称
    sinkQueue:
      type: memory
      # 队列容量
      capacity: 20000
  # 消息源配置
  source:
    test:
      # 消息源类型，目前支持：local、mqtt、kafka、rabbitmq
      type: mqtt
      # 关联通道
      channel: sourceQueue
      # 配置MQTT
      config:
        host: tcp://127.0.0.1:1883
        topic: test/stream
        qos: 1
        username: admin
        password: public
        # 为空默认为UUID生成
        clientId: clientId
        autoReconnect: true
        cleanSession: true
        keepAlive: 60
        connectionTimeout: 30
        timeToWait: 60000
    # 接受本地通道的数据，然后发送到MQTT Server
    test2:
      type: local
      channel: sinkQueue
  # 消息目标配置
  sink:
    # 接受处理
    test:
      # 消息目标类型，目前支持：default、mqtt、kafka、rabbitmq
      type: default
      # 关联通道
      channel: sourceQueue
      # 目标由几个固定线程去处理
      threads: 1
    # 发送处理
    test2:
      type: mqtt
      channel: sinkQueue
      threads: 1
      # 配置MQTT
      config:
        host: tcp://127.0.0.1:1883
        qos: 1
        username: admin
        password: public
        # 为空默认为UUID生成
        clientId: clientId
        autoReconnect: true
        cleanSession: true
        keepAlive: 60
        connectionTimeout: 30
        timeToWait: 60000
```

## 3. 发送数据
```java
@RunWith(SpringJUnit4ClassRunner.class)
@SpringBootTest(classes = TestApplication.class)
public class TestMqttSink {

    // 指定哪个通道
    @Channel("sinkQueue")
    private ChannelProcessor channelProcessor;

    @Test
    public void testSink() throws Exception {
        for (int i = 0; i < 100; i++) {
            Message<String> message = MessageBuilder.withPayload(String.format("this is %s message", i)).setHeader("topic", "stream").build();
            channelProcessor.send(message);
        }

        TimeUnit.SECONDS.sleep(5);
    }
}
```


在SpringBoot Yaml中配置参数

## 4. 订阅目标处理数据
```java
// 订阅哪个消息目标
@Sink("test")
@Component
public class MqttConsumer implements Consumer<String> {

    @Override
    public void accept(List<Message<String>> messages) {
        messages.forEach(m -> {
            // do something
        });
    }
}
```
