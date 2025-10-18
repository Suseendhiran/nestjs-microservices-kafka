import { NestFactory } from '@nestjs/core';
import { MicroserviceOptions, Transport } from '@nestjs/microservices';
import { AppModule } from './app.module';
import { Logger } from '@nestjs/common';
import { KafkaConstants } from './kafka/kafka.constants';
import { Kafka } from 'kafkajs';
import { DomainEvents } from './kafka/kafka.service';

async function bootstrap() {
  const app = await NestFactory.create(AppModule);
  const kafka = new Kafka({
    clientId: KafkaConstants.ClientId,
    brokers: ['localhost:9092'],
  })

  const admin = kafka.admin();
  await admin.connect();

  await admin.createTopics({
    topics: [{ topic: DomainEvents.UserCreated, numPartitions: 3, replicationFactor: 1 }],
  });

  await admin.disconnect();

  app.connectMicroservice<MicroserviceOptions>({
    transport: Transport.KAFKA,
    options: {
      client: {
        clientId: KafkaConstants.ClientId,
        brokers: ['localhost:9092'],
      },
      consumer: {
        groupId: KafkaConstants.ConsumerGroups.Default,
        allowAutoTopicCreation: true,
      },
    },
  });

  await app.startAllMicroservices();
  await app.listen(3000);

  Logger.debug(
    '🚀 NestJS application with Kafka is running on http://localhost:3000',
  );
  Logger.debug('📊 Kafdrop UI available at http://localhost:9000');
}

bootstrap();
