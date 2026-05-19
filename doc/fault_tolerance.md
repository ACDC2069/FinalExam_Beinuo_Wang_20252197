before

PS E:\DAC\DATA\kafka-lab> docker exec kafka1 kafka-topics --bootstrap-server kafka1:29092 --describe --topic sensor-events
Topic: sensor-events    TopicId: f6J0KgZKRrKpnm9lhU_fsg PartitionCount: 3       ReplicationFactor: 3    Configs: min.insync.replicas=2
    Topic: sensor-events    Partition: 0    Leader: 3       Replicas: 3,1,2 Isr: 2,1,3
        Topic: sensor-events    Partition: 1    Leader: 1       Replicas: 1,2,3 Isr: 2,1,3
        Topic: sensor-events    Partition: 2    Leader: 2       Replicas: 2,3,1 Isr: 2,1,3
PS E:\DAC\DATA\kafka-lab>


after 

PS E:\DAC\DATA\kafka-lab> docker exec kafka1 kafka-topics --bootstrap-server kafka1:29092 --describe --topic sensor-events
Topic: sensor-events    TopicId: f6J0KgZKRrKpnm9lhU_fsg PartitionCount: 3       ReplicationFactor: 3    Configs: min.insync.replicas=2
        Topic: sensor-events    Partition: 0    Leader: 1       Replicas: 3,1,2 Isr: 2,1
        Topic: sensor-events    Partition: 1    Leader: 1       Replicas: 1,2,3 Isr: 2,1
        Topic: sensor-events    Partition: 2    Leader: 2       Replicas: 2,3,1 Isr: 2,1
PS E:\DAC\DATA\kafka-lab>
