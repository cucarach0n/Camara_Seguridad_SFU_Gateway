import { Injectable, Logger, OnModuleDestroy, OnModuleInit } from '@nestjs/common';
import { spawn, execFile, ChildProcess } from 'child_process';
import { Readable } from 'stream';
import { AiDetectorService, AiDetectionConfig } from './ai/ai-detector.service';

export type { AiDetectionConfig };
export type VideoEncoder = 'h264_v4l2m2m' | 'libx264';

export interface VideoQualityConfig {
  resolution?: number;
  fps?: number;
  bitrateKbps?: number;
  preset?: string;
}

export interface StreamFailureInfo {
  cameraId: string;
  reason: string;
  exitCode: number | null;
  signal: NodeJS.Signals | null;
  transport: 'tcp' | 'udp';
  encoder: VideoEncoder;
  sawCseqDesync: boolean;
  receivedFrames: boolean;
  uptimeMs: number;
  spawnError?: string | null;
  probeError?: string | null;
  lastStderr: string[];
  timestamp: string;
}

@Injectable()
export class FfmpegStreamerService implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new Logger(FfmpegStreamerService.name);
  private processes = new Map<string, { process: ChildProcess; rtspUrl: string; backendIp: string; videoPort: number; audioPort: number; videoConfig?: VideoQualityConfig; aiConfig?: AiDetectionConfig }>();
  private streamGenerations = new Map<string, number>();
  private probeCache = new Map<string, { hasAudio: boolean; videoCodec: string; inputFps: number; rtspUrl: string }>();
  private preferredTransport = new Map<string, 'tcp' | 'udp'>();
  private retryCounts = new Map<string, number>();
  private readonly MAX_RETRIES = 0; // Fail-fast: Notificar al backend para que destruya y recree el PlainTransport sin congelar WebRTC
  private readonly RETRY_DELAY_MS = 3000;
  public onStreamFailed?: (failure: StreamFailureInfo) => void;
  private activeEncoder: VideoEncoder = 'libx264';

  private maskRtspUrl(url: string): string {
    return url.replace(/(rtsp:\/\/)([^/@\s]+)@/gi, '$1***@');
  }

  private isBannerOrProgressLine(line: string): boolean {
    if (!line) return true;
    if (/^frame=/i.test(line) || /\bspeed=\s*/i.test(line) || /^size=\s*/i.test(line)) return true;
    if (/^(ffmpeg version|built with|configuration:|lib(av|sw|postproc)\w+\s+\d|Metadata:|Duration:|Stream mapping:|Press \[q\]|Input #|Output #|Stream #)/i.test(line)) {
      return true;
    }
    return false;
  }

  private isLikelyErrorLine(line: string): boolean {
    return /(error|failed|timed?\s*out|timeout|connection\s+(refused|reset|closed)|broken pipe|server returned|401\b|403\b|404\b|454\b|461\b|500\b|503\b|cseq\s+\d+\s+expected|invalid data|end of file|i\/o error|no route to host|network is unreachable|conversion failed|immediate exit|unable to|could not|cannot|not found|unauthorized|permission denied|killed|out of memory)/i.test(
      line,
    );
  }

  constructor(private readonly aiDetectorService: AiDetectorService) {}

  async onModuleInit() {
    await this.resolveVideoEncoder();
  }

  public getActiveEncoder(): VideoEncoder {
    return this.activeEncoder;
  }

  public isStreamActive(cameraId: string): boolean {
    return this.processes.has(cameraId);
  }

  public getActiveCameraIds(): string[] {
    return Array.from(this.processes.keys());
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
   * Si ffprobe falla temporalmente, reutiliza el último perfil válido en caché para no perder el audio.
   */
  private async probeStream(
    cameraId: string,
    rtspUrl: string,
  ): Promise<{ hasAudio: boolean; videoCodec: string; inputFps: number; probeError: string | null }> {
    return new Promise((resolve) => {
      const args = [
        '-rtsp_transport', 'tcp',
        '-timeout', '5000000',
        '-v', 'error',
        '-show_entries', 'stream=codec_type,codec_name,avg_frame_rate,r_frame_rate',
        '-of', 'json',
        rtspUrl,
      ];
      const safeArgs = args.map((a) => (a === rtspUrl ? this.maskRtspUrl(a) : a));
      this.logger.log(`Probing RTSP stream (TCP): ffprobe ${safeArgs.join(' ')}`);

      const fallback = (probeError: string | null) => {
        const cached = this.probeCache.get(cameraId);
        if (cached && cached.rtspUrl === rtspUrl) {
          this.logger.warn(`FFprobe falló/timeout para cámara ${cameraId}. Reutilizando último perfil válido en caché (video=${cached.videoCodec}, fps=${cached.inputFps.toFixed(2)}, audio=${cached.hasAudio}).`);
          return { hasAudio: cached.hasAudio, videoCodec: cached.videoCodec, inputFps: cached.inputFps, probeError };
        }
        return { hasAudio: false, videoCodec: 'h264', inputFps: 0, probeError };
      };

      execFile('ffprobe', args, { timeout: 7000 }, (err, stdout, stderr) => {
        if (err) {
          const stderrMsg = stderr ? this.maskRtspUrl(stderr.toString().trim()) : '';
          const maskedErr = stderrMsg || this.maskRtspUrl(err.message);
          this.logger.warn(`FFprobe falló o superó el tiempo límite para cámara ${cameraId}: ${maskedErr}`);
          resolve(fallback(maskedErr.slice(0, 300)));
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

          this.probeCache.set(cameraId, { hasAudio, videoCodec, inputFps, rtspUrl });
          this.logger.log(`Resultado FFprobe: video=${videoCodec}, fps=${inputFps ? inputFps.toFixed(2) : 'desconocido'}, audio=${hasAudio}`);
          resolve({ hasAudio, videoCodec, inputFps, probeError: null });
        } catch {
          resolve(fallback('Respuesta JSON inválida de ffprobe'));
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
    aiConfig?: AiDetectionConfig,
  ): Promise<{ hasAudio: boolean; superseded?: boolean }> {
    const camIdStr = String(cameraId);
    // Token de generación para invalidar cualquier arranque/ffprobe anterior que quede rezagado
    const myGen = (this.streamGenerations.get(camIdStr) || 0) + 1;
    this.streamGenerations.set(camIdStr, myGen);

    if (this.processes.has(camIdStr)) {
      this.logger.warn(`El stream de la cámara ${camIdStr} ya está activo. Deteniéndolo antes de reiniciar.`);
      this.terminateProcess(camIdStr);
    }

    const normalizedCfg = this.normalizeVideoConfig(videoConfig);
    const aiEnabled = Boolean(aiConfig?.enabled && this.aiDetectorService.isReady());
    const aiFps = Math.max(1, Math.min(3, Math.round(Number(aiConfig?.fps) || 1)));

    this.logger.log(`Analizando flujo RTSP de la cámara ${camIdStr} (${this.maskRtspUrl(rtspUrl)})...`);
    const { hasAudio: streamHasAudio, videoCodec, inputFps, probeError } = await this.probeStream(camIdStr, rtspUrl);

    // Si llegó otra orden de inicio o una detención mientras corría ffprobe, abortar para no crear procesos zombis
    if (this.streamGenerations.get(camIdStr) !== myGen) {
      this.logger.warn(`Orden de inicio para cámara ${camIdStr} reemplazada/cancelada durante ffprobe (gen ${myGen}). Abortando spawn.`);
      return { hasAudio: false, superseded: true };
    }

    // Doble verificación de seguridad por si existiera un proceso remanente
    if (this.processes.has(camIdStr)) {
      this.terminateProcess(camIdStr);
    }

    const defaultTransport: 'tcp' | 'udp' = (process.env.RTSP_TRANSPORT || 'tcp').toLowerCase() === 'udp' ? 'udp' : 'tcp';
    const rtspTransport: 'tcp' | 'udp' = this.preferredTransport.get(camIdStr) || defaultTransport;

    this.logger.log(
      `Iniciando FFmpeg para cámara ${camIdStr}. Origen: ${videoCodec} (${inputFps ? inputFps.toFixed(2) : '?'} fps), Transporte RTSP: [${rtspTransport.toUpperCase()}], Encoder: [${this.activeEncoder}], Calidad: [${normalizedCfg.resolution === 0 ? 'Nativa' : normalizedCfg.resolution + 'p'} @ objetivo ${normalizedCfg.fps}fps, ${normalizedCfg.bitrateKbps}k, ${normalizedCfg.preset}], Audio: ${streamHasAudio}, IA: ${aiEnabled ? `ON (${aiFps}fps)` : 'OFF'}. Destino: ${backendIp} (V:${videoPort}, A:${audioPort})`
    );

    // Construir argumentos dinámicamente según transporte RTSP, encoder activo, calidad configurada y presencia de audio
    const args = [
      '-rtsp_transport', rtspTransport,
      '-buffer_size', '4096000', // Buffer de 4MB para absorber ráfagas de I-frames (aplica especialmente en UDP)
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

    if (aiEnabled) {
      // Salida secundaria MJPEG HD (hasta 720p) por pipe:3 para inferencia YOLO y galería de imágenes nítida.
      // - select + -fps_mode vfr elimina el lookahead de vf_fps y descarta frames antes de escalar.
      // - scale='min(1280,iw)':-2 entrega 1280x720 en cámaras HD sin reescalar cámaras de menor resolución.
      // - -threads 1 evita la cola de frame-threading del encoder mjpeg (ahorra 1 intervalo completo).
      // - -flush_packets 1 fuerza entrega inmediata del JPEG por pipe:3 sin retención en libavformat.
      const minIntervalSec = (1 / aiFps).toFixed(4);
      args.push(
        '-map', '0:v:0',
        '-vf', `select='isnan(prev_selected_t)+gte(t-prev_selected_t,${minIntervalSec})',scale='min(1280,iw)':-2`,
        '-fps_mode', 'vfr',
        '-threads', '1',
        '-flush_packets', '1',
        '-f', 'image2pipe',
        '-vcodec', 'mjpeg',
        '-q:v', '5',
        'pipe:3',
      );
    }

    args.push('-y');

    const safeArgs = args.map((a) => (a === rtspUrl ? this.maskRtspUrl(a) : a));
    this.logger.log(`Spawning FFmpeg con argumentos: ffmpeg ${safeArgs.join(' ')}`);
    const ffmpegProcess = spawn(
      'ffmpeg',
      args,
      aiEnabled ? { stdio: ['pipe', 'pipe', 'pipe', 'pipe'] } : undefined,
    );

    if (aiEnabled && aiConfig && ffmpegProcess.stdio[3]) {
      this.attachMjpegPipe(camIdStr, ffmpegProcess.stdio[3] as Readable, aiConfig);
    }

    ffmpegProcess.stdout?.on('data', (data) => {
      this.logger.debug(`[FFmpeg-cam-${camIdStr}-stdout]: ${data}`);
    });

    let sawCseqDesync = false;
    let receivedFrames = false;
    let spawnError: string | null = null;
    let lastErrorLine: string | null = null;
    const stderrBuffer: string[] = [];
    let stderrRemainder = '';
    const spawnedAt = Date.now();

    const recordStderrLine = (rawLine: string) => {
      const sanitized = this.maskRtspUrl(rawLine.trim());
      if (!sanitized) return;
      if (sanitized.includes('frame=')) {
        receivedFrames = true;
      }
      if (/CSeq\s+\d+\s+expected/i.test(sanitized)) {
        sawCseqDesync = true;
      }
      if (!this.isBannerOrProgressLine(sanitized)) {
        const clipped = sanitized.slice(0, 400);
        stderrBuffer.push(clipped);
        if (stderrBuffer.length > 12) {
          stderrBuffer.shift();
        }
        if (this.isLikelyErrorLine(clipped)) {
          lastErrorLine = clipped;
        }
      }
    };

    ffmpegProcess.stderr?.on('data', (data) => {
      const msg = data.toString();
      if (msg.includes('frame=')) {
        receivedFrames = true;
      }
      if (/CSeq\s+\d+\s+expected/i.test(msg)) {
        sawCseqDesync = true;
      }

      const combined = stderrRemainder + msg;
      const lines = combined.split(/\r\n|\n|\r/);
      stderrRemainder = lines.pop() || '';
      for (const line of lines) {
        recordStderrLine(line);
      }

      // Filtrar estadísticas ruidosas y enmascarar credenciales RTSP
      if (!msg.includes('frame=') && !msg.includes('speed=')) {
        this.logger.warn(`[FFmpeg-cam-${camIdStr}]: ${this.maskRtspUrl(msg.trim())}`);
      }
    });

    ffmpegProcess.on('close', (code, signal) => {
      if (stderrRemainder.trim()) {
        recordStderrLine(stderrRemainder);
        stderrRemainder = '';
      }

      const uptimeMs = Date.now() - spawnedAt;
      this.logger.warn(`El proceso FFmpeg de la cámara ${camIdStr} se cerró con código: ${code}${signal ? ` (señal: ${signal})` : ''}`);

      const processInfo = this.processes.get(camIdStr);
      // Solo actuar si el proceso que acaba de cerrar sigue siendo el proceso activo registrado
      if (processInfo && processInfo.process === ffmpegProcess) {
        this.aiDetectorService.clearCamera(camIdStr);
        this.processes.delete(camIdStr);

        let fallbackNote: string | null = null;
        // Fallback adaptativo TCP <-> UDP para cámaras con desincronización de CSeq (ej. EZVIZ/Hikvision)
        if (rtspTransport === 'tcp' && sawCseqDesync) {
          this.preferredTransport.set(camIdStr, 'udp');
          fallbackNote = 'Desincronización RTSP CSeq en TCP (cambiando a UDP)';
          this.logger.warn(
            `Desincronización RTSP CSeq detectada en TCP para cámara ${camIdStr}. Se usará transporte UDP en la próxima reconexión para aislar el canal de control.`
          );
        } else if (rtspTransport === 'udp' && !receivedFrames && uptimeMs < 15000) {
          this.preferredTransport.set(camIdStr, 'tcp');
          fallbackNote = 'Sin fotogramas recibidos en transporte UDP (revirtiendo a TCP)';
          this.logger.warn(
            `Transporte UDP no recibió fotogramas en cámara ${camIdStr}. Revirtiendo automáticamente a TCP.`
          );
        }

        const lastBuffered = stderrBuffer.length > 0 ? stderrBuffer[stderrBuffer.length - 1] : null;
        const reason = (
          spawnError ||
          fallbackNote ||
          lastErrorLine ||
          lastBuffered ||
          (probeError && uptimeMs < 15000 ? `FFprobe falló: ${probeError}` : null) ||
          `FFmpeg terminó inesperadamente (code=${code ?? 'null'}, signal=${signal ?? 'none'})`
        ).slice(0, 260);

        const failureInfo: StreamFailureInfo = {
          cameraId: camIdStr,
          reason,
          exitCode: code,
          signal,
          transport: rtspTransport,
          encoder: this.activeEncoder,
          sawCseqDesync,
          receivedFrames,
          uptimeMs,
          spawnError,
          probeError,
          lastStderr: [...stderrBuffer],
          timestamp: new Date().toISOString(),
        };

        // Cierre no intencional (stopStreaming no fue llamado). Intentar recuperación.
        this.handleRestart(camIdStr, processInfo, failureInfo);
      }
    });

    ffmpegProcess.on('error', (err) => {
      spawnError = this.maskRtspUrl(err.message);
      this.logger.error(`Error en el proceso FFmpeg de la cámara ${camIdStr}:`, err);
    });

    this.processes.set(camIdStr, {
      process: ffmpegProcess,
      rtspUrl,
      backendIp,
      videoPort,
      audioPort,
      videoConfig: normalizedCfg,
      aiConfig,
    });

    this.retryCounts.set(camIdStr, 0);

    return { hasAudio: streamHasAudio };
  }

  /**
   * Separa fotogramas JPEG individuales (SOI 0xFFD8 .. EOI 0xFFD9) desde pipe:3
   * y los envía al servicio de detección YOLO.
   */
  private attachMjpegPipe(cameraId: string, stream: Readable, aiConfig: AiDetectionConfig) {
    let buffer: Buffer<ArrayBufferLike> = Buffer.alloc(0);
    const SOI = Buffer.from([0xff, 0xd8]);
    const EOI = Buffer.from([0xff, 0xd9]);
    const MAX_BUFFER_BYTES = 2 * 1024 * 1024;

    stream.on('data', (chunk: Buffer) => {
      buffer = buffer.length === 0 ? chunk : Buffer.concat([buffer, chunk]);

      if (buffer.length > MAX_BUFFER_BYTES) {
        buffer = Buffer.alloc(0);
        return;
      }

      while (true) {
        const start = buffer.indexOf(SOI);
        if (start === -1) {
          buffer = Buffer.alloc(0);
          break;
        }
        const end = buffer.indexOf(EOI, start + 2);
        if (end === -1) {
          if (start > 0) {
            buffer = buffer.subarray(start);
          }
          break;
        }

        const frame = Buffer.from(buffer.subarray(start, end + 2));
        buffer = buffer.subarray(end + 2);
        this.aiDetectorService.submitFrame(cameraId, frame, aiConfig);
      }
    });

    stream.on('error', (err) => {
      this.logger.warn(`[FFmpeg-cam-${cameraId}-pipe3] Error leyendo stream MJPEG: ${err.message}`);
    });
  }

  private terminateProcess(cameraId: string) {
    const processInfo = this.processes.get(cameraId);
    if (!processInfo) return;

    const proc = processInfo.process;
    this.logger.log(`Deteniendo stream de la cámara: ${cameraId}`);

    // Quitar inmediatamente del mapa para que su evento 'close' se reconozca como intencional
    this.processes.delete(cameraId);
    this.retryCounts.delete(cameraId);
    this.aiDetectorService.clearCamera(cameraId);

    // 1. Intentar salida limpia enviando 'q' a stdin para que FFmpeg envíe RTSP TEARDOWN a la cámara
    try {
      if (proc.stdin && proc.stdin.writable) {
        proc.stdin.write('q');
      }
    } catch {
      // ignore
    }

    // 2. Enviar SIGTERM solo si el proceso realmente sigue vivo (exitCode === null && signalCode === null)
    setTimeout(() => {
      try {
        if (proc.exitCode === null && proc.signalCode === null) {
          proc.kill('SIGTERM');
        }
      } catch { }
    }, 500);

    // 3. Forzar SIGKILL de seguridad a los 3 segundos si aún no ha salido
    setTimeout(() => {
      try {
        if (proc.exitCode === null && proc.signalCode === null) {
          this.logger.warn(`FFmpeg de cámara ${cameraId} no respondió a cierre limpio, forzando SIGKILL`);
          proc.kill('SIGKILL');
        }
      } catch { }
    }, 3000);
  }

  stopStreaming(cameraId: string) {
    const camIdStr = String(cameraId);
    // Invalidar también cualquier ffprobe en curso para esta cámara
    this.streamGenerations.set(camIdStr, (this.streamGenerations.get(camIdStr) || 0) + 1);
    this.terminateProcess(camIdStr);
  }

  private handleRestart(
    cameraId: string,
    info: { rtspUrl: string; backendIp: string; videoPort: number; audioPort: number; videoConfig?: VideoQualityConfig; aiConfig?: AiDetectionConfig },
    failureInfo: StreamFailureInfo,
  ) {
    const retries = this.retryCounts.get(cameraId) || 0;
    if (retries < this.MAX_RETRIES) {
      this.retryCounts.set(cameraId, retries + 1);
      this.logger.log(`Reintentando conexión con la cámara ${cameraId} en ${this.RETRY_DELAY_MS / 1000}s... (Intento ${retries + 1}/${this.MAX_RETRIES})`);
      setTimeout(() => {
        if (!this.processes.has(cameraId)) {
          this.startStreaming(cameraId, info.rtspUrl, info.backendIp, info.videoPort, info.audioPort, info.videoConfig, info.aiConfig);
        }
      }, this.RETRY_DELAY_MS);
    } else {
      this.logger.warn(`Notificando fallo de stream de cámara ${cameraId} al backend para reinicio limpio. Motivo: ${failureInfo.reason}`);
      if (this.onStreamFailed) {
        this.onStreamFailed(failureInfo);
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
