const { Kafka } = require('kafkajs');
const axios = require('axios');
require('dotenv').config();

// Cấu hình Kafka
const kafka = new Kafka({
  clientId: 'weather-producer',
  brokers: ['13.213.52.88:9092'], // using ip kafka cluster 
});

const producer = kafka.producer();
// API OpenWeatherMap 
const WEATHER_API_KEY = process.env.WEATHER_API_KEY;
const CITIES = ['Hue', 'Hanoi', 'Ho Chi Minh', 'Da Nang', 'Can Tho'];

async function fetchWeatherData(city) {
  try {
    const response = await axios.get(
      `https://api.openweathermap.org/data/2.5/weather?q=${city}&appid=${WEATHER_API_KEY}&units=metric&lang=vi`
    );
    
    const data = response.data;
    return {
      city: data.name,
      country: data.sys.country,
      temperature: data.main.temp,
      feels_like: data.main.feels_like,
      humidity: data.main.humidity,
      pressure: data.main.pressure,
      weather: data.weather[0].description,
      wind_speed: data.wind.speed,
      timestamp: new Date().toISOString(),
    };
  } catch (error) {
    console.error(`Lỗi khi lấy dữ liệu thời tiết cho ${city}:`, error.message);
    return null;
  }
}

async function sendWeatherData() {
  await producer.connect();
  console.log(' Producer đã kết nối với Kafka');

  // sent message every 30s
  setInterval(async () => {
    for (const city of CITIES) {
      const weatherData = await fetchWeatherData(city);
      
      if (weatherData) {
        try {
          await producer.send({
            topic: 'weather-data',
            messages: [
              {
                key: city,
                value: JSON.stringify(weatherData),
                timestamp: Date.now().toString(),
              },
            ],
          });
          console.log(` Đã gửi dữ liệu thời tiết: ${city} - ${weatherData.temperature}°C`);
        } catch (error) {
          console.error('Lỗi khi gửi message:', error);
        }
      }
    }
  }, 30000); // 30s
}

// Tắt producer
process.on('SIGINT', async () => {
  console.log('\n Đang dừng Producer...');
  await producer.disconnect();
  process.exit(0);
});

sendWeatherData().catch(console.error);