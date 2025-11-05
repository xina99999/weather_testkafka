const { Kafka } = require('kafkajs');

const kafka = new Kafka({
  clientId: 'topic-admin',
  brokers: ['13.213.52.88:9092'],
});

const admin = kafka.admin();

async function createTopic() {
  try {
    await admin.connect();
    console.log(' Đã kết nối với Kafka Admin');

    // Tạo topic
    await admin.createTopics({
      topics: [
        {
          topic: 'weather-data',
          numPartitions: 3, // Số partition
          replicationFactor: 1, // Số replica
        },
      ],
    });

    console.log(' Đã tạo topic "weather-data" thành công');

    // Liệt kê các topic
    const topics = await admin.listTopics();
    console.log(' Danh sách topics:', topics);

    await admin.disconnect();
  } catch (error) {
    console.error(' Lỗi:', error.message);
    await admin.disconnect();
  }
}

createTopic();