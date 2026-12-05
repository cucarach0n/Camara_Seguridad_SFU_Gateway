import { Injectable, Logger, OnModuleDestroy, OnModuleInit } from '@nestjs/common';
import { Worker } from 'worker_threads';
import * as path from 'path';
import * as fs from 'fs';

export interface AiDetectionConfig {
  enabled: boolean;
  classes: string[];
  minConfidence: number;
  fps: number;
}

export interface DetectedObjectPayload {
  label: string;
  category: 'persona' | 'animal' | 'vehiculo' | 'otro';
  confidence: number;
  bbox: [number, number, number, number];
}

export interface AiLiveBoxesPayload {
  cameraId: string;
  timestamp: number;
  boxes: DetectedObjectPayload[];
}

export interface AiDetectionEventPayload {
  eventKey: string;
  isUpdate: boolean;
  cameraId: string;
  label: string;
  category: 'persona' | 'animal' | 'vehiculo' | 'otro';
  confidence: number;
  count: number;
  bboxes: Array<[number, number, number, number]>;
  detectedAt: string;
  endedAt: string;
  snapshotBase64?: string;
}

interface ActiveEpisode {
  eventKey: string;
  cameraId: string;
  label: string;
  category: 'persona' | 'animal' | 'vehiculo' | 'otro';
  startedAt: number;
  lastSeenAt: number;
  maxConfidence: number;
  maxCount: number;
  bestBboxes: Array<[number, number, number, number]>;
  bestSnapshotBase64?: string;
  closeTimer: NodeJS.Timeout;
}

interface PendingJob {
  cameraId: string;
  jpegBuffer: Buffer;
  config: AiDetectionConfig;
}

@Injectable()
export class AiDetectorService implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new Logger(AiDetectorService.name);
  private worker: Worker | null = null;
  private ready = false;
  private busy = false;
  private requestCounter = 0;

  // Cola acotada (máx 1 frame por cámara, política drop-oldest)
  private pendingFrames = new Map<string, PendingJob>();
  private activeJob: { requestId: number; job: PendingJob } | null = null;

  // Ventanas de agrupación (coalescing) por cámara y clase
  private activeEpisodes = new Map<string, ActiveEpisode>();
  // Rastrea si la cámara tenía cajas activas en vivo para emitir limpieza inmediata al desaparecer
  private hadLiveBoxes = new Map<string, boolean>();

  private readonly motionThreshold = Math.max(0, Number(process.env.AI_MOTION_THRESHOLD ?? 0.015));
  private readonly cooldownMs = Math.max(3, Number(process.env.AI_COOLDOWN_SEC ?? 15)) * 1000;

  public onDetectionEvent?: (payload: AiDetectionEventPayload) => void;
  public onLiveBoxes?: (payload: AiLiveBoxesPayload) => void;

  async onModuleInit() {
    const rawModelPath = process.env.AI_MODEL_PATH || './models/yolo11n.onnx';
    const modelPath = path.isAbsolute(rawModelPath)
      ? rawModelPath
      : path.resolve(process.cwd(), rawModelPath);

    if (!fs.existsSync(modelPath)) {
      this.logger.warn(
        `Modelo YOLO ONNX no encontrado en "${modelPath}". La detección IA permanecerá inactiva hasta colocar el archivo.`,
      );
      return;
    }

    const workerScript = path.join(__dirname, 'yolo.worker.js');
    if (!fs.existsSync(workerScript)) {
      this.logger.warn(`Worker YOLO compilado no encontrado en "${workerScript}".`);
      return;
    }

    const threads = Math.max(1, Number(process.env.AI_THREADS || 3));
    this.logger.log(`Iniciando worker YOLO11n ONNX (${modelPath}, threads=${threads})...`);

    try {
      this.worker = new Worker(workerScript, {
        workerData: { modelPath, threads },
      });

      this.worker.on('message', (msg: any) => this.handleWorkerMessage(msg));
      this.worker.on('error', (err) => {
        this.logger.error(`Error en worker YOLO: ${err.message}`);
        this.ready = false;
        this.busy = false;
      });
      this.worker.on('exit', (code) => {
        if (code !== 0) {
          this.logger.warn(`Worker YOLO finalizó con código ${code}`);
        }
        this.ready = false;
        this.busy = false;
      });
    } catch (err) {
      this.logger.error(`No se pudo iniciar worker YOLO: ${(err as Error).message}`);
    }
  }

  onModuleDestroy() {
    for (const ep of this.activeEpisodes.values()) {
      clearTimeout(ep.closeTimer);
    }
    this.activeEpisodes.clear();
    this.pendingFrames.clear();
    if (this.worker) {
      this.worker.terminate().catch(() => {});
      this.worker = null;
    }
  }

  isReady(): boolean {
    return this.ready && this.worker !== null;
  }

  submitFrame(cameraId: string, jpegBuffer: Buffer, config: AiDetectionConfig) {
    if (!this.isReady() || !config.enabled || !jpegBuffer || jpegBuffer.length < 100) {
      return;
    }

    // Política drop-oldest: reemplaza cualquier frame anterior sin procesar de esta cámara
    this.pendingFrames.set(cameraId, { cameraId, jpegBuffer, config });
    this.dispatchNext();
  }

  clearCamera(cameraId: string) {
    this.pendingFrames.delete(cameraId);

    if (this.hadLiveBoxes.get(cameraId)) {
      this.hadLiveBoxes.delete(cameraId);
      this.onLiveBoxes?.({
        cameraId,
        timestamp: Date.now(),
        boxes: [],
      });
    }

    for (const [key, ep] of this.activeEpisodes.entries()) {
      if (ep.cameraId === cameraId) {
        clearTimeout(ep.closeTimer);
        this.emitEpisode(ep, true);
        this.activeEpisodes.delete(key);
      }
    }

    if (this.worker && this.ready) {
      this.worker.postMessage({ type: 'clear', cameraId });
    }
  }

  private dispatchNext() {
    if (this.busy || !this.isReady() || !this.worker) return;
    const nextEntry = this.pendingFrames.entries().next();
    if (nextEntry.done) return;

    const [cameraId, job] = nextEntry.value;
    this.pendingFrames.delete(cameraId);

    this.busy = true;
    const requestId = ++this.requestCounter;
    this.activeJob = { requestId, job };

    this.worker.postMessage({
      type: 'infer',
      requestId,
      cameraId: job.cameraId,
      jpegBuffer: new Uint8Array(job.jpegBuffer),
      allowedClasses: job.config.classes,
      minConfidence: job.config.minConfidence,
      motionThreshold: this.motionThreshold,
    });
  }

  private handleWorkerMessage(msg: any) {
    if (msg.type === 'ready') {
      this.ready = true;
      this.logger.log(`✅ Motor YOLO11n ONNX listo (input=${msg.inputName}, output=${msg.outputName})`);
      this.dispatchNext();
      return;
    }

    if (msg.type === 'init-error') {
      this.ready = false;
      this.logger.error(`❌ Error inicializando modelo YOLO ONNX: ${msg.error}`);
      return;
    }

    if (msg.type === 'result') {
      const current = this.activeJob;
      this.activeJob = null;
      this.busy = false;

      if (msg.error) {
        this.logger.warn(`[YOLO cam-${msg.cameraId}] Error en inferencia: ${msg.error}`);
      } else if (current) {
        const camId = current.job.cameraId;
        if (Array.isArray(msg.detections) && msg.detections.length > 0) {
          this.hadLiveBoxes.set(camId, true);
          this.onLiveBoxes?.({
            cameraId: camId,
            timestamp: Date.now(),
            boxes: msg.detections,
          });
          this.processDetections(camId, msg.detections, current.job.jpegBuffer);
        } else if (!msg.skippedByMotion && this.hadLiveBoxes.get(camId)) {
          this.hadLiveBoxes.set(camId, false);
          this.onLiveBoxes?.({
            cameraId: camId,
            timestamp: Date.now(),
            boxes: [],
          });
        }
      }

      this.dispatchNext();
    }
  }

  private processDetections(
    cameraId: string,
    detections: DetectedObjectPayload[],
    jpegBuffer: Buffer,
  ) {
    const now = Date.now();

    // Agrupar detecciones del mismo frame por clase
    const byClass = new Map<string, DetectedObjectPayload[]>();
    for (const det of detections) {
      const list = byClass.get(det.label) || [];
      list.push(det);
      byClass.set(det.label, list);
    }

    const snapshotBase64 = jpegBuffer.toString('base64');

    for (const [label, items] of byClass.entries()) {
      const episodeKey = `${cameraId}:${label}`;
      const topConfidence = Math.max(...items.map((i) => i.confidence));
      const count = items.length;
      const bboxes = items.map((i) => i.bbox);
      const category = items[0].category;

      const existing = this.activeEpisodes.get(episodeKey);
      if (existing) {
        clearTimeout(existing.closeTimer);
        existing.lastSeenAt = now;
        if (count > existing.maxCount) {
          existing.maxCount = count;
        }
        if (topConfidence > existing.maxConfidence) {
          existing.maxConfidence = topConfidence;
          existing.bestBboxes = bboxes;
          existing.bestSnapshotBase64 = snapshotBase64;
        }
        existing.closeTimer = setTimeout(() => {
          this.activeEpisodes.delete(episodeKey);
          this.emitEpisode(existing, true);
        }, this.cooldownMs);
      } else {
        const eventKey = `${cameraId}_${label}_${now}`;
        const episode: ActiveEpisode = {
          eventKey,
          cameraId,
          label,
          category,
          startedAt: now,
          lastSeenAt: now,
          maxConfidence: topConfidence,
          maxCount: count,
          bestBboxes: bboxes,
          bestSnapshotBase64: snapshotBase64,
          closeTimer: setTimeout(() => {
            this.activeEpisodes.delete(episodeKey);
            this.emitEpisode(episode, true);
          }, this.cooldownMs),
        };
        this.activeEpisodes.set(episodeKey, episode);
        this.logger.log(
          `🎯 [YOLO cam-${cameraId}] Detectado: ${label} (${category}) x${count} · ${Math.round(topConfidence * 100)}%`,
        );
        // Emitir inmediatamente al inicio del episodio para alerta en vivo y persistencia inicial
        this.emitEpisode(episode, false);
      }
    }
  }

  private emitEpisode(ep: ActiveEpisode, isUpdate: boolean) {
    if (!this.onDetectionEvent) return;
    this.onDetectionEvent({
      eventKey: ep.eventKey,
      isUpdate,
      cameraId: ep.cameraId,
      label: ep.label,
      category: ep.category,
      confidence: Number(ep.maxConfidence.toFixed(3)),
      count: ep.maxCount,
      bboxes: ep.bestBboxes,
      detectedAt: new Date(ep.startedAt).toISOString(),
      endedAt: new Date(ep.lastSeenAt).toISOString(),
      snapshotBase64: ep.bestSnapshotBase64,
    });
  }
}
