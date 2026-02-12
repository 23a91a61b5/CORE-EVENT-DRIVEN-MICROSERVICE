const request = require('supertest');
const API_URL = 'http://localhost:3000';

describe('Event-Driven Microservice Integration Tests', () => {
  it('should generate a new event via POST', async () => {
    const res = await request(API_URL)
      .post('/events/generate')
      .send({
        userId: "test_user_99",
        eventType: "PRODUCT_VIEW"
      });
    
    expect(res.statusCode).toEqual(201);
    expect(res.body).toHaveProperty('eventId');
  });

  it('should retrieve processed events via GET', async () => {
    // Wait for Kafka consumer to process the message
    await new Promise((r) => setTimeout(r, 2000));

    const res = await request(API_URL).get('/events/processed');
    expect(res.statusCode).toEqual(200);
    expect(Array.isArray(res.body)).toBe(true);
  });
});