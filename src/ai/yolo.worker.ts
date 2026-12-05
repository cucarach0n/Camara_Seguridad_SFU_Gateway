import { parentPort, workerData } from 'worker_threads';
import * as ort from 'onnxruntime-node';
import sharp from 'sharp';

const MODEL_INPUT_SIZE = 640;
const MOTION_W = 160;
const MOTION_H = 90;
const MOTION_PIXEL_DELTA = 22;
const NMS_IOU_THRESHOLD = 0.45;

const COCO_CLASSES: readonly string[] = [
  'person', 'bicycle', 'car', 'motorcycle', 'airplane', 'bus', 'train', 'truck', 'boat', 'traffic light',
  'fire hydrant', 'stop sign', 'parking meter', 'bench', 'bird', 'cat', 'dog', 'horse', 'sheep', 'cow',
  'elephant', 'bear', 'zebra', 'giraffe', 'backpack', 'umbrella', 'handbag', 'tie', 'suitcase', 'frisbee',
  'skis', 'snowboard', 'sports ball', 'kite', 'baseball bat', 'baseball glove', 'skateboard', 'surfboard',
  'tennis racket', 'bottle', 'wine glass', 'cup', 'fork', 'knife', 'spoon', 'bowl', 'banana', 'apple',
  'sandwich', 'orange', 'broccoli', 'carrot', 'hot dog', 'pizza', 'donut', 'cake', 'chair', 'couch',
  'potted plant', 'bed', 'dining table', 'toilet', 'tv', 'laptop', 'mouse', 'remote', 'keyboard',
  'cell phone', 'microwave', 'oven', 'toaster', 'sink', 'refrigerator', 'book', 'clock', 'vase',
  'scissors', 'teddy bear', 'hair drier', 'toothbrush',
];

export type DetectionCategory = 'persona' | 'animal' | 'vehiculo' | 'otro';

const ANIMAL_CLASSES = new Set([
  'bird', 'cat', 'dog', 'horse', 'sheep', 'cow', 'elephant', 'bear', 'zebra', 'giraffe',
]);

const VEHICLE_CLASSES = new Set([
  'bicycle', 'car', 'motorcycle', 'airplane', 'bus', 'train', 'truck', 'boat',
]);

function mapCategory(label: string): DetectionCategory {
  if (label === 'person') return 'persona';
  if (ANIMAL_CLASSES.has(label)) return 'animal';
  if (VEHICLE_CLASSES.has(label)) return 'vehiculo';
  return 'otro';
}

interface RawBox {
  x1: number;
  y1: number;
  x2: number;
  y2: number;
  confidence: number;
  classId: number;
  label: string;
  category: DetectionCategory;
}

interface NormalizedDetection {
  label: string;
  category: DetectionCategory;
  confidence: number;
  bbox: [number, number, number, number]; // [x, y, w, h] normalizado 0..1
}

interface WorkerRequest {
  type: 'infer' | 'clear';
  requestId?: number;
  cameraId: string;
  jpegBuffer?: Uint8Array;
  allowedClasses?: string[];
  minConfidence?: number;
  motionThreshold?: number;
}

const prevGrayFrames = new Map<string, Uint8Array>();
const tensorFloatData = new Float32Array(3 * MODEL_INPUT_SIZE * MODEL_INPUT_SIZE);
const INV_255 = 1 / 255.0;
const PAD_GRAY_NORM = 114 * INV_255;
let session: ort.InferenceSession | null = null;
let inputName = 'images';
let outputName = 'output0';

function computeIoU(a: RawBox, b: RawBox): number {
  const interX1 = Math.max(a.x1, b.x1);
  const interY1 = Math.max(a.y1, b.y1);
  const interX2 = Math.min(a.x2, b.x2);
  const interY2 = Math.min(a.y2, b.y2);
  const interArea = Math.max(0, interX2 - interX1) * Math.max(0, interY2 - interY1);
  if (interArea <= 0) return 0;
  const areaA = Math.max(0, a.x2 - a.x1) * Math.max(0, a.y2 - a.y1);
  const areaB = Math.max(0, b.x2 - b.x1) * Math.max(0, b.y2 - b.y1);
  return interArea / (areaA + areaB - interArea + 1e-6);
}

function applyClassNms(boxes: RawBox[], iouThreshold: number): RawBox[] {
  const sorted = [...boxes].sort((a, b) => b.confidence - a.confidence);
  const kept: RawBox[] = [];

  for (const candidate of sorted) {
    let suppressed = false;
    for (const selected of kept) {
      if (selected.classId === candidate.classId && computeIoU(selected, candidate) > iouThreshold) {
        suppressed = true;
        break;
      }
    }
    if (!suppressed) {
      kept.push(candidate);
    }
  }
  return kept;
}

function hasMotionFromRgb(
  cameraId: string,
  rawRgb: Buffer,
  width: number,
  height: number,
  threshold: number,
): boolean {
  if (threshold <= 0) return true;

  const total = MOTION_W * MOTION_H;
  const current = new Uint8Array(total);
  const stepX = width / MOTION_W;
  const stepY = height / MOTION_H;

  let idxOut = 0;
  for (let y = 0; y < MOTION_H; y++) {
    const srcRow = Math.min(height - 1, Math.floor(y * stepY)) * width;
    for (let x = 0; x < MOTION_W; x++) {
      const srcX = Math.min(width - 1, Math.floor(x * stepX));
      const rgbIdx = (srcRow + srcX) * 3;
      // Luma rápida Rec.601 en aritmética entera para evitar una segunda decodificación JPEG
      current[idxOut++] = (77 * rawRgb[rgbIdx] + 150 * rawRgb[rgbIdx + 1] + 29 * rawRgb[rgbIdx + 2]) >> 8;
    }
  }

  const previous = prevGrayFrames.get(cameraId);
  prevGrayFrames.set(cameraId, current);

  if (!previous || previous.length !== total) {
    // Primer fotograma de la cámara: ejecutar inferencia para inicializar detecciones
    return true;
  }

  let changed = 0;
  for (let i = 0; i < total; i++) {
    if (Math.abs(current[i] - previous[i]) >= MOTION_PIXEL_DELTA) {
      changed++;
    }
  }

  return changed / total >= threshold;
}

async function runInferenceFromRgb(
  rawRgb: Buffer,
  origW: number,
  origH: number,
  allowedClassIds: Set<number>,
  minConfidence: number,
): Promise<NormalizedDetection[]> {
  if (!session) return [];

  // Letterbox preservando relación de aspecto a 640x640
  const scale = Math.min(MODEL_INPUT_SIZE / origW, MODEL_INPUT_SIZE / origH);
  const resizedW = Math.round(origW * scale);
  const resizedH = Math.round(origH * scale);
  const padX = Math.floor((MODEL_INPUT_SIZE - resizedW) / 2);
  const padY = Math.floor((MODEL_INPUT_SIZE - resizedH) / 2);

  const planeSize = MODEL_INPUT_SIZE * MODEL_INPUT_SIZE;

  if (resizedW === origW && resizedH === origH) {
    // Ruta rápida (0 copias/resizes extra en sharp): pipe:3 ya entrega 640px de ancho
    tensorFloatData.fill(PAD_GRAY_NORM);
    for (let y = 0; y < origH; y++) {
      const dstRow = (padY + y) * MODEL_INPUT_SIZE + padX;
      const srcRow = y * origW;
      for (let x = 0; x < origW; x++) {
        const srcIdx = (srcRow + x) * 3;
        const dstIdx = dstRow + x;
        tensorFloatData[dstIdx] = rawRgb[srcIdx] * INV_255;
        tensorFloatData[planeSize + dstIdx] = rawRgb[srcIdx + 1] * INV_255;
        tensorFloatData[2 * planeSize + dstIdx] = rawRgb[srcIdx + 2] * INV_255;
      }
    }
  } else {
    // Respaldo si el frame no viene escalado a 640x<=640 (sigue sin re-decodificar JPEG)
    const { data: rgbBuffer } = await sharp(rawRgb, {
      raw: { width: origW, height: origH, channels: 3 },
    })
      .resize(resizedW, resizedH, { fit: 'fill' })
      .extend({
        top: padY,
        bottom: MODEL_INPUT_SIZE - resizedH - padY,
        left: padX,
        right: MODEL_INPUT_SIZE - resizedW - padX,
        background: { r: 114, g: 114, b: 114 },
      })
      .raw()
      .toBuffer({ resolveWithObject: true });

    for (let i = 0; i < planeSize; i++) {
      const idx = i * 3;
      tensorFloatData[i] = rgbBuffer[idx] * INV_255;
      tensorFloatData[planeSize + i] = rgbBuffer[idx + 1] * INV_255;
      tensorFloatData[2 * planeSize + i] = rgbBuffer[idx + 2] * INV_255;
    }
  }

  const inputTensor = new ort.Tensor('float32', tensorFloatData, [1, 3, MODEL_INPUT_SIZE, MODEL_INPUT_SIZE]);
  const results = await session.run({ [inputName]: inputTensor });
  const output = results[outputName];
  if (!output) return [];

  const dims = output.dims; // Esperado: [1, 84, 8400]
  const outData = output.data as Float32Array;
  const numChannels = dims[1] || 84;
  const numAnchors = dims[2] || 8400;
  const numClasses = numChannels - 4;

  const candidates: RawBox[] = [];

  for (let a = 0; a < numAnchors; a++) {
    let bestClassId = -1;
    let bestScore = minConfidence;

    for (const classId of allowedClassIds) {
      if (classId < 0 || classId >= numClasses) continue;
      const score = outData[(4 + classId) * numAnchors + a];
      if (score >= bestScore) {
        bestScore = score;
        bestClassId = classId;
      }
    }

    if (bestClassId === -1) continue;

    const cx = outData[0 * numAnchors + a];
    const cy = outData[1 * numAnchors + a];
    const w = outData[2 * numAnchors + a];
    const h = outData[3 * numAnchors + a];

    const x1 = Math.max(0, Math.min(origW, (cx - w / 2 - padX) / scale));
    const y1 = Math.max(0, Math.min(origH, (cy - h / 2 - padY) / scale));
    const x2 = Math.max(0, Math.min(origW, (cx + w / 2 - padX) / scale));
    const y2 = Math.max(0, Math.min(origH, (cy + h / 2 - padY) / scale));

    if (x2 - x1 < 4 || y2 - y1 < 4) continue;

    const label = COCO_CLASSES[bestClassId] || `class_${bestClassId}`;
    candidates.push({
      x1,
      y1,
      x2,
      y2,
      confidence: Number(bestScore.toFixed(3)),
      classId: bestClassId,
      label,
      category: mapCategory(label),
    });
  }

  const kept = applyClassNms(candidates, NMS_IOU_THRESHOLD);

  return kept.map((b) => ({
    label: b.label,
    category: b.category,
    confidence: b.confidence,
    bbox: [
      Number((b.x1 / origW).toFixed(4)),
      Number((b.y1 / origH).toFixed(4)),
      Number(((b.x2 - b.x1) / origW).toFixed(4)),
      Number(((b.y2 - b.y1) / origH).toFixed(4)),
    ],
  }));
}

async function init() {
  const { modelPath, threads } = workerData as { modelPath: string; threads: number };
  try {
    session = await ort.InferenceSession.create(modelPath, {
      executionProviders: ['cpu'],
      intraOpNumThreads: Math.max(1, threads || 3),
      interOpNumThreads: 1,
      graphOptimizationLevel: 'all',
    });
    inputName = session.inputNames[0] || 'images';
    outputName = session.outputNames[0] || 'output0';
    parentPort?.postMessage({ type: 'ready', inputName, outputName });
  } catch (err) {
    parentPort?.postMessage({ type: 'init-error', error: (err as Error).message });
  }
}

parentPort?.on('message', async (msg: WorkerRequest) => {
  if (msg.type === 'clear') {
    prevGrayFrames.delete(msg.cameraId);
    return;
  }

  if (msg.type === 'infer' && msg.jpegBuffer) {
    const start = Date.now();
    try {
      const buf = Buffer.from(msg.jpegBuffer);
      // Decodificar el JPEG una sola vez a RGB crudo para movimiento + inferencia
      const { data: rawRgb, info } = await sharp(buf)
        .removeAlpha()
        .raw()
        .toBuffer({ resolveWithObject: true });

      const motionOk = hasMotionFromRgb(
        msg.cameraId,
        rawRgb,
        info.width,
        info.height,
        msg.motionThreshold ?? 0.015,
      );
      if (!motionOk) {
        parentPort?.postMessage({
          type: 'result',
          requestId: msg.requestId,
          cameraId: msg.cameraId,
          skippedByMotion: true,
          inferenceMs: Date.now() - start,
          detections: [],
        });
        return;
      }

      const allowedSet = new Set<number>();
      const rawClasses = Array.isArray(msg.allowedClasses) && msg.allowedClasses.length > 0
        ? msg.allowedClasses
        : ['person', 'dog', 'cat', 'car'];

      for (const name of rawClasses) {
        const idx = COCO_CLASSES.indexOf(name.trim().toLowerCase());
        if (idx !== -1) allowedSet.add(idx);
      }

      const detections = await runInferenceFromRgb(
        rawRgb,
        info.width,
        info.height,
        allowedSet,
        msg.minConfidence ?? 0.5,
      );
      parentPort?.postMessage({
        type: 'result',
        requestId: msg.requestId,
        cameraId: msg.cameraId,
        skippedByMotion: false,
        inferenceMs: Date.now() - start,
        detections,
      });
    } catch (err) {
      parentPort?.postMessage({
        type: 'result',
        requestId: msg.requestId,
        cameraId: msg.cameraId,
        skippedByMotion: false,
        inferenceMs: Date.now() - start,
        detections: [],
        error: (err as Error).message,
      });
    }
  }
});

init();
