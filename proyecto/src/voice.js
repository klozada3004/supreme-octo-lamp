import { io } from 'socket.io-client';
import * as mediasoupClient from 'mediasoup-client';

const socket = io('https://animation-climatic-daunting.ngrok-free.dev');

socket.on('connect', () => {
  console.log('Socket conectado', socket.id);
});

socket.on('disconnect', () => {
  console.log('Socket desconectado');
});

socket.on('connect_error', (err) => {
  console.error('Socket ERROR', err);
});

let device;
let producerTransport;
let consumerTransport;
let audioProducer;
let videoProducer;
let isMuted = false;
let isCameraOff = false;

const btnConnect = document.getElementById('btn-connect');
const btnPublish = document.getElementById('btn-publish');
const statusText = document.getElementById('status');

btnConnect.addEventListener('click', connectAndInitialize);
btnPublish.addEventListener('click', startPublishing);

// ==========================================
// 1. CONEXIÓN E INICIALIZACIÓN
// ==========================================
async function connectAndInitialize() {
  statusText.innerText = "Estado: Conectando con la sala...";
  
  socket.emit('getRtpCapabilities', async (data) => {
     console.log('Respuesta getRtpCapabilities:', data);
    try {
      console.log('Creando Device...');
      device = new mediasoupClient.Device();
      console.log('Cargando Device...');
      await device.load({ routerRtpCapabilities: data.rtpCapabilities });
      
      statusText.innerText = "Estado: Conectado a la sala. Listo para hablar.";
      btnConnect.disabled = true;
      btnPublish.disabled = false;
      
      // Crear inmediatamente el canal de recepción en segundo plano
      await createReceiverTransport();

      // Consultar si ya hay gente hablando antes de que nosotros llegáramos
      socket.emit('getExistingProducers', ({ producerIds }) => {
        producerIds.forEach(({ producerId, kind }) => {
          subscribeToProducer(producerId, kind);
        });
      });
    } catch (error) {
      console.error(error);
      statusText.innerText = "Estado: Error al unirse a la sala.";
    }
  });
}

// ==========================================
// 2. CONFIGURACIÓN EMISORA (PRODUCER)
// ==========================================
async function startPublishing() {
  statusText.innerText = "Estado: Abriendo cámara y micrófono...";

  socket.emit('createWebRtcTransport', { sender: true }, async ({ params }) => {
    if (params.error) return console.error(params.error);

    producerTransport = device.createSendTransport(params);

    // ==============================
    // CONNECT TRANSPORT
    // ==============================
    producerTransport.on('connect', async ({ dtlsParameters }, callback, errback) => {
      try {
        socket.emit('transport-connect', {
          dtlsParameters,
          sender: true
        });
        callback();
      } catch (error) {
        errback(error);
      }
    });

    // ==============================
    // PRODUCE
    // ==============================
    producerTransport.on('produce', async (parameters, callback, errback) => {
      try {
        socket.emit('transport-produce',{
            kind: parameters.kind,
            rtpParameters: parameters.rtpParameters,
          },
          ({ id }) => {
            callback({ id });
          }
        );
      } catch (error) {D
        errback(error);
      }
    });

    // ==============================
    // GET MEDIA
    // ==============================
    try {
      const stream = await navigator.mediaDevices.getUserMedia({
        audio: true,
        video: true
      });

      const audioTrack = stream.getAudioTracks()[0];
      const videoTrack = stream.getVideoTracks()[0];

      // ==============================
      // PRODUCERS
      // ==============================
      audioProducer = await producerTransport.produce({
        track: audioTrack
      });

      videoProducer = await producerTransport.produce({
        track: videoTrack
      });

      // ==============================
      //  MOSTRAR MI CÁMARA LOCAL
      // ==============================
      const localVideo = document.createElement('video');
      localVideo.id = 'local-video';
      localVideo.srcObject = stream;
      localVideo.autoplay = true;
      localVideo.muted = true;
      localVideo.playsInline = true;

      const container = document.getElementById('videos') || document.body;

      container.appendChild(localVideo);
      //ACTIVAR BOTÓN DE MUTE AQUÍ
      document.getElementById('btn-mute').disabled = false;
      //ACTIVAR BOTON DE CAMARA
      document.getElementById('btn-camera').disabled = false;
      
      statusText.innerText = "Estado: Transmitiendo audio y video 🎥";
      btnPublish.disabled = true;

    } catch (error) {
      console.error(error);
      statusText.innerText = "Estado: No se pudo acceder a cámara/micrófono";
    }
  });
}
//BOTON DE MUTE
document.getElementById('btn-mute').addEventListener('click', () => {

  if (!audioProducer) {
    console.log("Aún no estás transmitiendo audio");
    return;
  }

  if (!isMuted) {
    audioProducer.pause();
    isMuted = true;
    document.getElementById('btn-mute').innerText = "🔇 Desmutear";
    console.log("Micrófono apagado");
  } else {
    audioProducer.resume();
    isMuted = false;
    document.getElementById('btn-mute').innerText = "🎤 Mutear";
    console.log("Micrófono encendido");
  }
});
//BOTON DE APAGAR CAMARA
document.getElementById('btn-camera').addEventListener('click', () => {

  if (!videoProducer) {
    console.log("❌ videoProducer aún no existe");
    return;
  }

  if (!isCameraOff) {
    videoProducer.pause(); // 🔴 apaga cámara
    isCameraOff = true;
    document.getElementById('btn-camera').innerText = "📷 Encender cámara";
    console.log("Cámara apagada");
  } else {
    videoProducer.resume(); // 🟢 enciende cámara
    isCameraOff = false;
    document.getElementById('btn-camera').innerText = "📷 Apagar cámara";
    console.log("Cámara encendida");
  }

});
// ==========================================
// 3. CONFIGURACIÓN RECEPTORA (CONSUMER MULTIUSUARIO)
// ==========================================
async function createReceiverTransport() {
  return new Promise((resolve) => {
    socket.emit('createWebRtcTransport', { sender: false }, async ({ params }) => {
      if (params.error) return console.error(params.error);

      consumerTransport = device.createRecvTransport(params);

      consumerTransport.on('connect', async ({ dtlsParameters }, callback, errback) => {
        try {
          socket.emit('transport-connect', { dtlsParameters, sender: false });
          callback();
        } catch (error) { errback(error); }
      });

      resolve();
    });
  });
}
// =============================================================
// 4. CONSUMIR INDIVIDUALMENTE EL FLUJO DE UN USUARIO ESPECIFICO
// =============================================================
async function subscribeToProducer(producerId, kind) {
  if (!consumerTransport) return;

  socket.emit(
    'consume',
    {
      producerId,
      rtpCapabilities: device.rtpCapabilities
    },
    async ({ params, error }) => {

      if (error) {
        return console.error(
          'Error consumiendo flujo:',
          error
        );
      }

      const consumer = await consumerTransport.consume(params);

      // ==============================
      // Crear elemento dinámico
      // ==============================
      const mediaElement = kind === 'video' ? document.createElement('video') : document.createElement('audio');

      mediaElement.id = `${kind}-${producerId}`;
      mediaElement.autoplay = true;

      // IMPORTANTE para video en navegador móvil
      if (kind === 'video') {
        mediaElement.playsInline = true;
        mediaElement.muted = false;
      }

      mediaElement.srcObject =
        new MediaStream([
          consumer.track
        ]);

      // ==============================
      // Contenedor (mejor práctica)
      // ==============================
      const container = document.getElementById('videos') || document.body;
      container.appendChild(mediaElement);

      // ==============================
      // Reanudar consumo
      // ==============================
      socket.emit(`consumer-resume-${consumer.id}`);

      console.log(
        `🔊 Recibiendo ${kind} remoto: ${producerId}`
      );
    }
  );
}

// ==========================================
// 5. ESCUCHADORES DE EVENTOS EN TIEMPO REAL
// ==========================================

// Se activa cuando otro usuario empieza a hablar en la sala
socket.on('new-producer-available', ({ producerId, kind }) => {
  console.log(`📢 Alguien empezó a hablar. Intentando escuchar...`);
  subscribeToProducer(producerId,kind);
});

// Se activa cuando otro usuario deja de transmitir o cierra la pestaña
socket.on('producer-closed',({ producerId, kind }) => {
    const mediaElement =
      document.getElementById(
        `${kind}-${producerId}`
      );

    if (mediaElement) {
      mediaElement.srcObject = null;
      mediaElement.remove();
    }
  }
);