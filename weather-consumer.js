const { Kafka } = require('kafkajs');

// Cấu hình Kafka
const kafka = new Kafka({
  clientId: 'weather-consumer',
  brokers: ['13.213.52.88:9092'],  // using ip kafka cluster 
});

const consumer = kafka.consumer({ 
  groupId: 'weather-group',
  
  sessionTimeout: 30000,
});

async function consumeWeatherData() {
  await consumer.connect();
  console.log(' Consumer đã kết nối với Kafka');

  await consumer.subscribe({ 
    topic: 'weather-data', 
    fromBeginning: false 
  });

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      try {
        const weatherData = JSON.parse(message.value.toString());
        
        console.log('\n ========== DỮ LIỆU THỜI TIẾT ==========');
        console.log(`🏙️  Thành phố: ${weatherData.city}`);
        console.log(`🌡️  Nhiệt độ: ${weatherData.temperature}°C (cảm giác như ${weatherData.feels_like}°C)`);
        console.log(`💧 Độ ẩm: ${weatherData.humidity}%`);
        console.log(`🌬️  Tốc độ gió: ${weatherData.wind_speed} m/s`);
        console.log(`☁️  Thời tiết: ${weatherData.weather}`);
        console.log(`🔘 Áp suất: ${weatherData.pressure} hPa`);
        console.log(`⏰ Thời gian: ${weatherData.timestamp}`);
        console.log('=========================================\n');

        // 
        processWeatherAlert(weatherData);
        
      } catch (error) {
        console.error('Lỗi khi xử lý message:', error);
      }
    },
  });
}

// Ví dụ: Cảnh báo nhiệt độ cao
function processWeatherAlert(data) {
  if (data.temperature > 35) {
    console.log(`🚨 CẢNH BÁO: Nhiệt độ ở ${data.city} rất cao (${data.temperature}°C)!`);
  }
  
  if (data.temperature < 15) {
    console.log(`❄️ CẢNH BÁO: Nhiệt độ ở ${data.city} thấp (${data.temperature}°C)!`);
  }
  
  if (data.humidity > 90) {
    console.log(`💦 CẢNH BÁO: Độ ẩm ở ${data.city} rất cao (${data.humidity}%)!`);
  }
}

// Tắt consumer
process.on('SIGINT', async () => {
  console.log('\n Đang dừng Consumer...');
  await consumer.disconnect();
  process.exit(0);
});

consumeWeatherData().catch(console.error);