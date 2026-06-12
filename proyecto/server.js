import express from 'express';
import { createServer } from 'http';
import { Server } from 'socket.io';
import * as mediasoup from 'mediasoup';
import path from 'path';
import { fileURLToPath } from 'url';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const app = express();
const httpServer = createServer(app);
const io = new Server(httpServer, {
  cors: { origin: "*" }
});
app.use(express.static(path.join(__dirname, 'dist')));

// ==========================================
// CONFIGURACIÓN Y ESTADO DE MEDIASOUP
// ==========================================
let worker;
let router;

const mediaCodecs = [
  {
    kind: 'audio',
    mimeType: 'audio/opus',
    clockRate: 48000,
    channels: 2
  },
  {
    kind: 'video',
    mimeType: 'video/VP8',
    clockRate: 90000,
    parameters: {}
  }
];

// Estructura de datos para almacenar el estado de la sala única
const roomState = {
  // socket.id -> { sendTransport, recvTransport }
  transports: new Map(),
  // socket.id -> {
  //   audio: Producer,
  //   video: Producer
  // }
  producers: new Map(),
  // socket.id -> Map(producerId -> consumer)
  consumers: new Map()
};

async function startMediasoup() {
  worker = await mediasoup.createWorker({
    rtcMinPort: 2000,
    rtcMaxPort: 2020,
  });

  worker.on('died', () => {
    console.error('mediasoup Worker murió. Saliendo...');
    process.exit(1);
  });

  router = await worker.createRouter({ mediaCodecs });
  console.log('🚀 Servidor Mediasoup Multiusuario (Sala Única) Iniciado');
}

startMediasoup();

async function createWebRtcTransport(router) {
  return await router.createWebRtcTransport({
    listenIps: [{ ip: '0.0.0.0', announcedIp: '10.52.93.78' }],
    enableUdp: true,
    enableTcp: true,
    preferUdp: true,
  });
}

// ==========================================
// SEÑALIZACIÓN CON SOCKET.IO (SALA ÚNICA)
// ==========================================
io.on('connection', (socket) => {
  console.log(`👤 Usuario conectado: ${socket.id}`);
  // 1. Enviar capacidades del router
  socket.on('getRtpCapabilities', (callback) => {
    callback({ rtpCapabilities: router.rtpCapabilities });
  });
  // 2. Informar al cliente si ya existen otros productores activos en la sala
  socket.on('getExistingProducers', (callback) => {
    const activeProducers = [];

    for (const [id, producers] of roomState.producers.entries()) {
      // No enviarse a sí mismo
      if (id === socket.id) continue;
      // AUDIO
      if (producers.audio) {
        activeProducers.push({
          producerId: producers.audio.id,
          kind: 'audio'
        });
      }
      // VIDEO
      if (producers.video) {
        activeProducers.push({
          producerId: producers.video.id,
          kind: 'video'
        });
      }
    }
    callback({
      producerIds: activeProducers
    });
  });
  // 3. Crear WebRtcTransport dinámicamente y guardarlo por Socket ID
  socket.on('createWebRtcTransport', async ({ sender }, callback) => {
    try {
      const transport = await createWebRtcTransport(router);

      if (!roomState.transports.has(socket.id)) {
        roomState.transports.set(socket.id, { 
          sendTransport: null, 
          recvTransport: null 
        });
      }

      const clientTransports = roomState.transports.get(socket.id);
      if (sender) clientTransports.sendTransport = transport;
      else clientTransports.recvTransport = transport;

      callback({
        params: {
          id: transport.id,
          iceParameters: transport.iceParameters,
          iceCandidates: transport.iceCandidates,
          dtlsParameters: transport.dtlsParameters,
        }
      });
    } catch (error) {
      console.error('Error creando transport:', error);
      callback({ error: error.message });
    }
  });
  // 4. Conectar el transporte específico del usuario
  socket.on('transport-connect', async ({ dtlsParameters, sender }) => {
    const clientTransports = roomState.transports.get(socket.id);
    if (clientTransports) {
      const transport = sender ? clientTransports.sendTransport : clientTransports.recvTransport;
      if (transport) await transport.connect({ dtlsParameters });
    }
  });
  // 5. Crear el Producer de un usuario y notificar a toda la sala
  socket.on('transport-produce', async ({ kind, rtpParameters }, callback) => {
    try {
      const clientTransports = roomState.transports.get(socket.id);
      if (!clientTransports || !clientTransports.sendTransport) {
        return callback({
          error: 'Transporte emisor no encontrado'
        });
      }
      const producer = await clientTransports.sendTransport.produce({
        kind,
        rtpParameters
      });
      // Crear estructura del usuario si no existe
      if (!roomState.producers.has(socket.id)) {
        roomState.producers.set(socket.id, {});
      }
      const userProducers = roomState.producers.get(socket.id);

      // Guardar audio o video
      userProducers[kind] = producer;

      console.log(`📡 [${socket.id}] Empezó a transmitir ${kind} (Producer: ${producer.id})`);

      // NOTIFICAR A TODOS
      socket.broadcast.emit('new-producer-available', {
        producerId: producer.id,
        kind: producer.kind
      });

      // =========================
      // IMPORTANTE: limpieza
      // =========================

      // Cuando el producer se cierre manualmente (mute / stop camera)
      producer.on('close', () => {
        socket.broadcast.emit('producer-closed', {
          producerId: producer.id,
          kind: producer.kind
        });
      });

      // Cuando el transporte muere
      producer.on('transportclose', () => {
        producer.close();
      });

      callback({
        id: producer.id
      });

    } catch (error) {
      console.error('Error al producir:', error);
      callback({
        error: error.message
      });
    }
  });

  // 6. Crear un Consumer para que este usuario escuche a un Producer específico
  socket.on('consume', async ({ producerId, rtpCapabilities }, callback) => {
    try {
      const clientTransports = roomState.transports.get(socket.id);
      if (!clientTransports || !clientTransports.recvTransport) {
        return callback({ error: 'Transporte receptor no encontrado' });
      }

      if (!router.canConsume({ producerId, rtpCapabilities })) {
        return callback({ error: 'No se puede consumir este producer' });
      }

      const consumer = await clientTransports.recvTransport.consume({
        producerId,
        rtpCapabilities,
        paused: true,
      });

      // Almacenar el consumer de forma organizada
      if (!roomState.consumers.has(socket.id)) {
        roomState.consumers.set(socket.id, new Map());
      }
      roomState.consumers.get(socket.id).set(producerId, consumer);

      // Evento único para reanudar este consumer específico
      socket.on(`consumer-resume-${consumer.id}`, async () => {
        await consumer.resume();
        console.log(`🔊 Enviando audio del producer [${producerId}] al usuario [${socket.id}]`);
      });

      callback({
        params: {
          id: consumer.id,
          producerId,
          kind: consumer.kind,
          rtpParameters: consumer.rtpParameters,
        }
      });
    } catch (error) {
      console.error('Error al consumir:', error);
      callback({ error: error.message });
    }
  });
  // 7. Desconectar adecuadamente los usuarios
  socket.on('disconnect', () => {
    console.log(`❌ Usuario desconectado: ${socket.id}`);

    // ==============================
    // 1. Cerrar audio + video producers
    // ==============================
    const userProducers = roomState.producers.get(socket.id);
    if (userProducers) {

      if (userProducers.audio) {
        socket.broadcast.emit('producer-closed', {
          producerId: userProducers.audio.id,
          kind: 'audio'
        });

        userProducers.audio.close();
      }

      if (userProducers.video) {
        socket.broadcast.emit('producer-closed', {
          producerId: userProducers.video.id,
          kind: 'video'
        });

        userProducers.video.close();
      }

      roomState.producers.delete(socket.id);
    }

    // ==============================
    // 2. Cerrar consumers del usuario
    // ==============================
    const userConsumers = roomState.consumers.get(socket.id);

    if (userConsumers) {
      for (const consumer of userConsumers.values()) {
        consumer.close();
      }
      roomState.consumers.delete(socket.id);
    }

    // ==============================
    // 3. Limpiar consumers de otros usuarios
    // ==============================
    for (const [otherUserId, consumersMap] of roomState.consumers.entries()) {
      if (userProducers?.audio && consumersMap.has(userProducers.audio.id)) {
        consumersMap.get(userProducers.audio.id).close();
        consumersMap.delete(userProducers.audio.id);
      }

      if (userProducers?.video && consumersMap.has(userProducers.video.id)) {
        consumersMap.get(userProducers.video.id).close();
        consumersMap.delete(userProducers.video.id);
      }
    }

    // ==============================
    // 4. Cerrar transportes
    // ==============================
    const clientTransports = roomState.transports.get(socket.id);

    if (clientTransports) {
      if (clientTransports.sendTransport) clientTransports.sendTransport.close();
      if (clientTransports.recvTransport) clientTransports.recvTransport.close();
      roomState.transports.delete(socket.id);
    }
  });
});

const PORT = process.env.PORT || 3000;
httpServer.listen(PORT, '0.0.0.0', () => {
  console.log(`Servidor escuchando en http://127.0.0.1:${PORT}`);
});

// ==========================================
// FUNCIÓN PARA LIBERAR PUERTOS Y CERRAR RECURSOS
// ==========================================
async function gracefulShutdown() {
  console.log('\n🛑 Iniciando proceso de cierre limpio...');

  // 1. Cerrar todos los consumidores y productores de la sala
  console.log('--- Cerrando flujos de medios... ---');
  for (const [socketId, producer] of roomState.producers.entries()) {
    producer.close();
  }
  for (const [socketId, consumersMap] of roomState.consumers.entries()) {
    for (const consumer of consumersMap.values()) {
      consumer.close();
    }
  }

  // 2. Cerrar todos los transportes WebRTC abiertos
  console.log('--- Destruyendo transportes WebRTC... ---');
  for (const [socketId, clientTransports] of roomState.transports.entries()) {
    if (clientTransports.sendTransport) clientTransports.sendTransport.close();
    if (clientTransports.recvTransport) clientTransports.recvTransport.close();
  }

  // 3. Matar el proceso del Worker de Mediasoup (Libera puertos rtcMinPort/MaxPort)
  if (worker) {
    console.log('--- Terminando Worker de Mediasoup... ---');
    worker.close();
  }

  // 4. Cerrar el servidor HTTP (Esto libera el puerto 3000 de inmediato)
  if (httpServer) {
    console.log('--- Liberando puerto del servidor HTTP... ---');
    await new Promise((resolve) => {
      httpServer.close(() => {
        console.log('✨ Puerto 3000 liberado con éxito.');
        resolve();
      });
    });
  }

  console.log('👋 Cierre completado. Saliendo de forma segura.\n');
  process.exit(0);
}

// Capturar CTRL+C en la terminal
process.on('SIGINT', gracefulShutdown);

// Capturar señal de terminación estándar (ej. de herramientas de despliegue o contenedores)
process.on('SIGTERM', gracefulShutdown);