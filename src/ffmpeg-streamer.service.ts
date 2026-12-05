import { Injectable, Logger, OnModuleDestroy, OnModuleInit } from '@nestjs/common';
import { spawn, execFile, ChildProcess } from 'child_process';

export type VideoEncoder = 'h264_v4l2m2m' | 'libx264';

export interface VideoQualityConfig {
  resolution?: number;
  fps?: number;
  bitrateKbps?: number;
  preset?: string;
}

@Injectable()
export class FfmpegStreamerService implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new Logger(FfmpegStreamerService.name);
  private processes = new Map<string, { process: ChildProcess; rtspUrl: string; backendIp: string; videoPort: number; audioPort: number; videoConfig?: VideoQualityConfig }>();
  private retryCounts = new Map<string, number>();
  private readonly MAX_RETRIES = 0; // Fail-fast: Notificar al backend para que destruya y recree el PlainTransport sin congelar WebRTC
  private readonly RETRY_DELAY_MS = 3000;
  public onStreamFailed?: (cameraId: string) => void;
  private activeEncoder: VideoEncoder = 'libx264';

  async onModuleInit() {
    await this.resolveVideoEncoder();
  }

  public getActiveEncoder(): VideoEncoder {
    return this.activeEncoder;
  }

  public isStreamActive(cameraId: string): boolean {
    return this.processes.has(cameraId);
  }

  /**
   * Resuelve el codificador de video disponible:
   * Prioriza h264_v4l2m2m (Hardware V4L2 M2M) si está disponible y validado por smoke-test.
   * En caso contrario realiza fallback transparente a libx264 (Software).
   */
  private async resolveVideoEncoder(): Promise<void> {
    const mode = (process.env.VIDEO_ENCODER_MODE || 'auto').toLowerCase();

    if (mode === 'sw') {
      this.activeEncoder = 'libx264';
      this.logger.log('Codificador forzado a software (libx264) vía VIDEO_ENCODER_MODE=sw.');
      return;
    }

    if (process.platform !== 'linux' && mode === 'auto') {
      this.activeEncoder = 'libx264';
      this.logger.log(`Plataforma ${process.platform} no es Linux (V4L2 M2M no aplica). Usando libx264.`);
      return;
    }

    const hwWorking = await this.testV4L2Encoder();
    if (hwWorking) {
      this.activeEncoder = 'h264_v4l2m2m';
      this.logger.log('✅ Aceleración por hardware V4L2 M2M detectada y activada: h264_v4l2m2m');
    } else {
      if (mode === 'hw') {
        this.logger.error('❌ Se configuró VIDEO_ENCODER_MODE=hw pero h264_v4l2m2m no respondió al test de hardware.');
      }
      this.activeEncoder = 'libx264';
      this.logger.log('ℹ️ h264_v4l2m2m no disponible en este dispositivo. Fallback automático a libx264 (CPU).');
    }
  }

  /**
   * Realiza una prueba sintética no bloqueante (dry run) para verificar si el
   * encoder h264_v4l2m2m y el dispositivo /dev/video* del kernel responden adecuadamente.
   */
  private testV4L2Encoder(): Promise<boolean> {
    return new Promise((resolve) => {
      const args = ['-f', 'lavfi', '-i', 'nullsrc=s=64x64:d=0.1', '-c:v', 'h264_v4l2m2m', '-f', 'null', '-'];
      this.logger.debug(`Ejecutando prueba sintética de encoder HW: ffmpeg ${args.join(' ')}`);

      let finished = false;
      const timeout = setTimeout(() => {
        if (!finished) {
          finished = true;
          try {
            testProcess.kill('SIGKILL');
          } catch (e) {
            // ignore
          }
          resolve(false);
        }
      }, 3000);

      const testProcess = spawn('ffmpeg', args);

      testProcess.on('close', (code) => {
        if (!finished) {
          finished = true;
          clearTimeout(timeout);
          resolve(code === 0);
        }
      });

      testProcess.on('error', () => {
        if (!finished) {
          finished = true;
          clearTimeout(timeout);
          resolve(false);
        }
      });
    });
  }

  private normalizeVideoConfig(cfg?: VideoQualityConfig): Required<VideoQualityConfig> {
    const allowedRes = [0, 480, 720, 1080, 1440];
    const allowedPresets = ['ultrafast', 'superfast', 'veryfast'];

    const rawRes = Number(cfg?.resolution);
    const resolution = allowedRes.includes(rawRes) ? rawRes : 1080;
    const fps = Math.max(10, Math.min(30, Math.round(Number(cfg?.fps) || 20)));
    const bitrateKbps = Math.max(500, Math.min(6000, Math.round(Number(cfg?.bitrateKbps) || 2500)));
    const rawPreset = String(cfg?.preset || 'veryfast');
    const preset = allowedPresets.includes(rawPreset) ? rawPreset : 'veryfast';

    return { resolution, fps, bitrateKbps, preset };
  }

  /**
   * Construye los argumentos de video respetando los requerimientos de WebRTC
   * (Baseline profile, sin B-frames, GOP fijo cada 2s) y aplicando la calidad configurada por cámara.
   */
  private buildVideoArgs(videoConfig?: VideoQualityConfig, inputFps = 0): string[] {
    const { resolution, fps, bitrateKbps, preset } = this.normalizeVideoConfig(videoConfig);
    // Ajustar al mínimo entre el FPS objetivo y el FPS real de la cámara para no inventar frames duplicados
    const effectiveFps = inputFps > 1 ? Math.min(fps, Math.max(10, Math.round(inputFps))) : fps;
    const gop = String(effectiveFps * 3); // Keyframe cada 3 segundos para balancear arranque WebRTC y carga VBV en 1080p
    const level = resolution === 0 || resolution >= 1080 ? '4.1' : '3.1';
    const vf =
      resolution === 0
        ? `format=yuv420p,fps=${effectiveFps},setpts=PTS-STARTPTS`
        : `format=yuv420p,scale=-2:'min(${resolution},ih)',fps=${effectiveFps},setpts=PTS-STARTPTS`;

    const baseArgs = [
      '-map', '0:v:0',
      '-vf', vf,
      '-pix_fmt', 'yuv420p',
      '-g', gop,
      '-bf', '0', // Desactiva B-frames, crucial para WebRTC
    ];

    if (this.activeEncoder === 'h264_v4l2m2m') {
      return [
        ...baseArgs,
        '-c:v', 'h264_v4l2m2m',
        '-b:v', `${bitrateKbps}k`,
      ];
    }

    // Configuración libx264 para WebRTC: CRF acotado + single-slice (sin sliced-threads)
    // Evita VBV underflow en keyframes 1080p manteniendo baja latencia y timestamps monotónicos
    const vbvBufsize = Math.max(1000, Math.round(bitrateKbps * 0.8));
    return [
      ...baseArgs,
      '-c:v', 'libx264',
      '-preset', preset,
      '-threads', '3',
      '-profile:v', 'baseline',
      '-level', level,
      '-crf', '24',
      '-maxrate', `${bitrateKbps}k`,
      '-bufsize', `${vbvBufsize}k`,
      '-x264-params', 'rc-lookahead=0:sync-lookahead=0:mbtree=0:bframes=0:sliced-threads=0:repeat-headers=1:ipratio=1.1',
      '-sc_threshold', '0',
    ];
  }

  /**
   * Analiza en una sola conexión RTSP si hay audio, el códec de video y los FPS reales de la cámara.
   */
  private async probeStream(rtspUrl: string): Promise<{ hasAudio: boolean; videoCodec: string; inputFps: number }> {
    return new Promise((resolve) => {
      const args = [
        '-rtsp_transport', 'tcp',
        '-v', 'error',
        '-show_entries', 'stream=codec_type,codec_name,avg_frame_rate,r_frame_rate',
        '-of', 'json',
        rtspUrl,
      ];
      this.logger.log(`Probing RTSP stream (TCP): ffprobe ${args.join(' ')}`);

      execFile('ffprobe', args, { timeout: 8000 }, (err, stdout) => {
        if (err) {
          this.logger.warn(`FFprobe falló o superó el tiempo límite. Usando fallback (h264, sin audio): ${err.message}`);
          resolve({ hasAudio: false, videoCodec: 'h264', inputFps: 0 });
          return;
        }
        try {
          const parsed = JSON.parse(stdout.toString());
          const streams: any[] = Array.isArray(parsed?.streams) ? parsed.streams : [];
          const videoStream = streams.find((s) => s.codec_type === 'video');
          const hasAudio = streams.some((s) => s.codec_type === 'audio');
          const videoCodec = videoStream?.codec_name || 'h264';

          const parseFraction = (val?: string) => {
            if (!val || !val.includes('/')) return Number(val) || 0;
            const [num, den] = val.split('/').map(Number);
            return den > 0 ? num / den : 0;
          };
          const avgFps = parseFraction(videoStream?.avg_frame_rate);
          const rawFps = parseFraction(videoStream?.r_frame_rate);
          const inputFps = avgFps > 1 && avgFps <= 60 ? avgFps : (rawFps > 1 && rawFps <= 60 ? rawFps : 0);

          this.logger.log(`Resultado FFprobe: video=${videoCodec}, fps=${inputFps ? inputFps.toFixed(2) : 'desconocido'}, audio=${hasAudio}`);
          resolve({ hasAudio, videoCodec, inputFps });
        } catch {
          resolve({ hasAudio: false, videoCodec: 'h264', inputFps: 0 });
        }
      });
    });
  }

  async startStreaming(
    cameraId: string,
    rtspUrl: string,
    backendIp: string,
    videoPort: number,
    audioPort: number,
    videoConfig?: VideoQualityConfig,
  ): Promise<boolean> {
    if (this.processes.has(cameraId)) {
      this.logger.warn(`El stream de la cámara ${cameraId} ya está activo. Deteniéndolo antes de reiniciar.`);
      this.stopStreaming(cameraId);
    }

    const normalizedCfg = this.normalizeVideoConfig(videoConfig);
    this.logger.log(`Analizando flujo RTSP de la cámara ${cameraId} (${rtspUrl})...`);
    const { hasAudio: streamHasAudio, videoCodec, inputFps } = await this.probeStream(rtspUrl);

    this.logger.log(
      `Iniciando FFmpeg para cámara ${cameraId}. Origen: ${videoCodec} (${inputFps ? inputFps.toFixed(2) : '?'} fps), Encoder: [${this.activeEncoder}], Calidad: [${normalizedCfg.resolution === 0 ? 'Nativa' : normalizedCfg.resolution + 'p'} @ objetivo ${normalizedCfg.fps}fps, ${normalizedCfg.bitrateKbps}k, ${normalizedCfg.preset}], Audio: ${streamHasAudio}. Destino: ${backendIp} (V:${videoPort}, A:${audioPort})`
    );

    // Construir argumentos dinámicamente según encoder activo, calidad configurada y presencia de audio
    const args = [
      '-rtsp_transport', 'tcp',
      '-buffer_size', '4096000', // Buffer de 4MB para absorber ráfagas de I-frames y evitar CSeq desync
      '-timeout', '10000000', // 10s timeout de lectura/conexión
      '-probesize', '2000000', // 2MB probesize para arranque rápido manteniendo SPS/PPS
      '-analyzeduration', '2000000', // 2s máximo de análisis inicial
      '-reorder_queue_size', '4000', // Tolerar paquetes desordenados por jitter de red local
      '-max_delay', '500000', // Tolerar hasta 500ms de jitter de red
      '-err_detect', 'ignore_err', // Ignorar errores de NAL y slices dañados en vez de cerrar
      '-fflags', '+genpts+discardcorrupt+nobuffer', // Descartar paquetes corruptos sin frenar el flujo
      '-use_wallclock_as_timestamps', '1', // Evita saltos PTS hacia atrás en cámaras RTSP (ej. Tapo)
      '-user_agent', 'VLC/3.0.16 LibVLC/3.0.16',
      '-i', rtspUrl,
      ...this.buildVideoArgs(normalizedCfg, inputFps),
      '-f', 'rtp',
      '-ssrc', '11111',
      '-payload_type', '101',
      `rtp://${backendIp}:${videoPort}?pkt_size=1200&buffer_size=2097152`
    ];

    if (streamHasAudio) {
      args.push(
        '-map', '0:a:0',
        '-c:a', 'libopus',
        '-ab', '128k',
        '-ar', '48000',
        '-ac', '2',
        '-af', 'aresample=async=1,asetpts=PTS-STARTPTS', // Sincronizar audio y reescribir timestamps desde 0
        '-f', 'rtp',
        '-ssrc', '22222',
        '-payload_type', '102',
        `rtp://${backendIp}:${audioPort}?pkt_size=1200&buffer_size=2097152`
      );
    }

    args.push('-y');

    this.logger.log(`Spawning FFmpeg con argumentos: ffmpeg ${args.join(' ')}`);
    const ffmpegProcess = spawn('ffmpeg', args);

    ffmpegProcess.stdout.on('data', (data) => {
      this.logger.debug(`[FFmpeg-cam-${cameraId}-stdout]: ${data}`);
    });

    ffmpegProcess.stderr.on('data', (data) => {
      const msg = data.toString();
      // Filtrar estadísticas ruidosas
      if (!msg.includes('frame=') && !msg.includes('speed=')) {
        this.logger.warn(`[FFmpeg-cam-${cameraId}]: ${msg.trim()}`);
      }
    });

    ffmpegProcess.on('close', (code) => {
      this.logger.warn(`El proceso FFmpeg de la cámara ${cameraId} se cerró con código: ${code}`);

      const processInfo = this.processes.get(cameraId);
      this.processes.delete(cameraId);

      if (processInfo) {
        // Cierre no intencional (stopStreaming no fue llamado). Intentar recuperación.
        this.handleRestart(cameraId, processInfo);
      }
    });

    ffmpegProcess.on('error', (err) => {
      this.logger.error(`Error en el proceso FFmpeg de la cámara ${cameraId}:`, err);
    });

    this.processes.set(cameraId, {
      process: ffmpegProcess,
      rtspUrl,
      backendIp,
      videoPort,
      audioPort,
      videoConfig: normalizedCfg,
    });

    this.retryCounts.set(cameraId, 0);

    return streamHasAudio;
  }

  stopStreaming(cameraId: string) {
    const processInfo = this.processes.get(cameraId);
    if (processInfo) {
      this.logger.log(`Deteniendo stream de la cámara: ${cameraId}`);

      // 1. Intentar salida limpia enviando 'q' a stdin para que FFmpeg envíe RTSP TEARDOWN a la cámara
      try {
        if (processInfo.process.stdin && processInfo.process.stdin.writable) {
          processInfo.process.stdin.write('q');
        }
      } catch (e) {
        // ignore
      }

      // 2. Enviar SIGTERM tras un breve margen si sigue vivo
      setTimeout(() => {
        try {
          if (this.processes.has(cameraId) || !processInfo.process.killed) {
            processInfo.process.kill('SIGTERM');
          }
        } catch (e) { }
      }, 300);

      // 3. Forzar SIGKILL de seguridad a los 3 segundos
      setTimeout(() => {
        if (this.processes.has(cameraId)) {
          this.logger.warn(`FFmpeg de cámara ${cameraId} no respondió a cierre limpio, forzando SIGKILL`);
          try {
            processInfo.process.kill('SIGKILL');
          } catch (e) { }
        }
      }, 3000);

      this.processes.delete(cameraId);
      this.retryCounts.delete(cameraId);
    }
  }

  private handleRestart(cameraId: string, info: { rtspUrl: string; backendIp: string; videoPort: number; audioPort: number; videoConfig?: VideoQualityConfig }) {
    const retries = this.retryCounts.get(cameraId) || 0;
    if (retries < this.MAX_RETRIES) {
      this.retryCounts.set(cameraId, retries + 1);
      this.logger.log(`Reintentando conexión con la cámara ${cameraId} en ${this.RETRY_DELAY_MS / 1000}s... (Intento ${retries + 1}/${this.MAX_RETRIES})`);
      setTimeout(() => {
        if (!this.processes.has(cameraId)) {
          this.startStreaming(cameraId, info.rtspUrl, info.backendIp, info.videoPort, info.audioPort, info.videoConfig);
        }
      }, this.RETRY_DELAY_MS);
    } else {
      this.logger.warn(`Notificando fallo de stream de cámara ${cameraId} al backend para reinicio limpio.`);
      if (this.onStreamFailed) {
        this.onStreamFailed(cameraId);
      }
    }
  }

  stopAllStreams() {
    this.logger.log('Deteniendo todos los streams de FFmpeg activos hacia el backend...');
    for (const cameraId of this.processes.keys()) {
      this.stopStreaming(cameraId);
    }
  }

  onModuleDestroy() {
    this.logger.log('Deteniendo todos los streams de FFmpeg activos en la destrucción del módulo...');
    this.stopAllStreams();
  }
}
