import { Injectable, Logger, OnModuleDestroy } from '@nestjs/common';
import { Discovery, Onvif } from 'onvif';
import * as http from 'http';
import * as https from 'https';
import * as crypto from 'crypto';

export interface DiscoveredCamera {
  ip: string;
  port: number;
  xaddr: string;
  name: string;
  hardware: string;
  urn: string;
  ptzHint: boolean;
}

export interface InspectedProfile {
  token: string;
  name: string;
  resolution: string;
  encoding: string;
  fps: number | null;
  bitrate: number | null;
  rtspUrl: string;
  ptzSupported: boolean;
}

export interface InspectedCameraResult {
  host: string;
  port: number;
  soportaPtz: boolean;
  deviceInfo: {
    manufacturer: string;
    model: string;
    firmwareVersion: string;
    serialNumber: string;
  };
  profiles: InspectedProfile[];
}

export interface OnvifDeviceConfig {
  cameraId: string;
  host: string;
  port?: number;
  username?: string;
  password?: string;
  profileToken?: string;
}

interface PtzCapabilities {
  continuousPanTilt: boolean;
  continuousZoom: boolean;
  relativePanTilt: boolean;
  relativeZoom: boolean;
}

interface CachedOnvifEntry {
  cam: Onvif;
  cacheKey: string;
  lastUsed: number;
  profileToken?: string;
  ptzCaps: PtzCapabilities;
  ptzWatchdog?: NodeJS.Timeout;
}

@Injectable()
export class OnvifService implements OnModuleDestroy {
  private readonly logger = new Logger(OnvifService.name);
  private clientCache = new Map<string, CachedOnvifEntry>();
  private eventSubscriptions = new Set<string>();
  private readonly PTZ_WATCHDOG_MS = 2500;
  private readonly CACHE_TTL_MS = 5 * 60 * 1000;
  private cleanupTimer: NodeJS.Timeout;
  public onMotionEvent?: (payload: { cameraId: string; topic: string; isMotion: boolean; timestamp: string }) => void;

  constructor() {
    this.cleanupTimer = setInterval(() => this.evictStaleClients(), 60000);
  }

  private evictStaleClients() {
    const now = Date.now();
    for (const [key, entry] of this.clientCache.entries()) {
      if (!this.eventSubscriptions.has(key) && now - entry.lastUsed > this.CACHE_TTL_MS) {
        if (entry.ptzWatchdog) clearTimeout(entry.ptzWatchdog);
        entry.cam.close().catch(() => {});
        this.clientCache.delete(key);
      }
    }
  }

  private buildCacheKey(cfg: OnvifDeviceConfig): string {
    return `${cfg.cameraId}:${cfg.host}:${cfg.port || 80}:${cfg.username || ''}`;
  }

  /**
   * Obtiene o crea una instancia Onvif conectada y cacheada para baja latencia en comandos PTZ.
   */
  private async getClient(cfg: OnvifDeviceConfig, forceReconnect = false): Promise<CachedOnvifEntry> {
    const cacheKey = this.buildCacheKey(cfg);
    const existing = this.clientCache.get(cacheKey);

    if (existing && !forceReconnect && !existing.cam.closed) {
      existing.lastUsed = Date.now();
      if (cfg.profileToken) existing.profileToken = cfg.profileToken;
      return existing;
    }

    if (existing) {
      if (existing.ptzWatchdog) clearTimeout(existing.ptzWatchdog);
      await existing.cam.close().catch(() => {});
      this.clientCache.delete(cacheKey);
    }

    const port = cfg.port && cfg.port > 0 ? Number(cfg.port) : 80;
    const cam = new Onvif({
      hostname: cfg.host.trim(),
      port,
      username: cfg.username?.trim() || undefined,
      password: cfg.password ?? undefined,
      timeout: 8000,
    });

    cam.on('warn', (err) => {
      this.logger.debug(`[ONVIF ${cfg.host}:${port}] Warn: ${err.message}`);
    });
    cam.on('error', (err) => {
      this.logger.debug(`[ONVIF ${cfg.host}:${port}] Error: ${err.message}`);
    });

    await cam.connect();

    const resolvedProfileToken =
      cfg.profileToken ||
      cam.defaultProfile?.token ||
      cam.profiles?.[0]?.token;

    // Detectar qué espacios PTZ soporta realmente el nodo de la cámara (PanTilt vs Zoom, Continuous vs Relative)
    const ptzCaps: PtzCapabilities = {
      continuousPanTilt: true,
      continuousZoom: false,
      relativePanTilt: false,
      relativeZoom: false,
    };

    if (cam.uri?.ptz) {
      try {
        const nodes = await cam.ptz.getNodes();
        const activeProfile = cam.profiles?.find((p) => p.token === resolvedProfileToken) || cam.profiles?.[0];
        const targetNodeToken = activeProfile?.PTZConfiguration?.nodeToken;
        const node = nodes.find((n) => n.token === targetNodeToken) || nodes[0];
        const spaces = node?.supportedPTZSpaces;

        if (spaces) {
          // xml2js/linerase devuelve objeto único cuando hay 1 espacio o array cuando hay >1
          const hasSpace = (val: unknown): boolean =>
            Array.isArray(val) ? val.length > 0 : Boolean(val && typeof val === 'object');

          const cPanTilt = hasSpace(spaces.continuousPanTiltVelocitySpace);
          const cZoom = hasSpace(spaces.continuousZoomVelocitySpace);
          const rPanTilt = hasSpace(spaces.relativePanTiltTranslationSpace);
          const rZoom = hasSpace(spaces.relativeZoomTranslationSpace);

          ptzCaps.continuousPanTilt = cPanTilt || (!rPanTilt && !cZoom && !rZoom);
          ptzCaps.continuousZoom = cZoom;
          ptzCaps.relativePanTilt = rPanTilt;
          ptzCaps.relativeZoom = rZoom;
          this.logger.debug(
            `[ONVIF ${cfg.host}] Capacidades PTZ detectadas: ${JSON.stringify(ptzCaps)}`,
          );
        }
      } catch (nodeErr) {
        this.logger.debug(
          `[ONVIF ${cfg.host}] No se pudieron consultar PTZNodes (${(nodeErr as Error).message}), usando PanTilt por defecto.`,
        );
      }
    }

    const entry: CachedOnvifEntry = {
      cam,
      cacheKey,
      lastUsed: Date.now(),
      profileToken: resolvedProfileToken,
      ptzCaps,
    };

    this.clientCache.set(cacheKey, entry);
    return entry;
  }

  private async withRetryClient<T>(
    cfg: OnvifDeviceConfig,
    fn: (entry: CachedOnvifEntry) => Promise<T>,
  ): Promise<T> {
    try {
      const entry = await this.getClient(cfg, false);
      return await fn(entry);
    } catch (err) {
      const msg = (err as Error).message || '';
      if (msg.includes('no soporta') || msg.includes('ONVIF SOAP Fault')) {
        throw err;
      }
      this.logger.debug(`Reintentando operación ONVIF con conexión fresca para cámara ${cfg.cameraId}: ${msg}`);
      const entry = await this.getClient(cfg, true);
      return await fn(entry);
    }
  }

  /**
   * Descubre cámaras ONVIF en la red local (LAN) mediante WS-Discovery (UDP multicast 3702).
   */
  async discoverCameras(timeoutMs = 3500): Promise<DiscoveredCamera[]> {
    this.logger.log(`Iniciando escaneo WS-Discovery ONVIF en LAN (${timeoutMs}ms)...`);

    const onDiscoveryError = (err: Error) => {
      this.logger.debug(`[WS-Discovery] Aviso de respuesta/socket: ${err.message}`);
    };

    Discovery.on('error', onDiscoveryError);
    try {
      const rawResults = await Discovery.probe({
        timeout: timeoutMs,
        resolve: false,
        type: 'udp4',
      });

      const foundMap = new Map<string, DiscoveredCamera>();

      for (const item of rawResults) {
        try {
          const probeMatches = (item as Record<string, any>)?.probeMatches;
          const match = Array.isArray(probeMatches?.probeMatch)
            ? probeMatches.probeMatch[0]
            : probeMatches?.probeMatch;
          if (!match) continue;

          const xaddrsRaw = String(match.XAddrs || '').trim();
          const firstXAddr = xaddrsRaw.split(/\s+/).find(Boolean);
          if (!firstXAddr) continue;

          const parsedUrl = new URL(firstXAddr);
          const ip = parsedUrl.hostname;
          const port = parsedUrl.port
            ? parseInt(parsedUrl.port, 10)
            : parsedUrl.protocol === 'https:'
              ? 443
              : 80;

          const scopesStr = String(match.scopes || match.Scopes || '');
          const scopes = scopesStr.split(/\s+/).filter(Boolean);

          const extractScopeValue = (prefix: string): string => {
            const found = scopes.find((s) => s.toLowerCase().startsWith(prefix.toLowerCase()));
            if (!found) return '';
            const rawVal = found.slice(prefix.length);
            try {
              return decodeURIComponent(rawVal).replace(/_/g, ' ');
            } catch {
              return rawVal;
            }
          };

          const name = extractScopeValue('onvif://www.onvif.org/name/');
          const hardware = extractScopeValue('onvif://www.onvif.org/hardware/');
          const ptzHint = scopes.some((s) => s.toLowerCase().includes('/type/ptz'));
          const urn = String(match.endpointReference?.address || `${ip}:${port}`);

          const key = `${ip}:${port}`;
          if (!foundMap.has(key)) {
            foundMap.set(key, {
              ip,
              port,
              xaddr: firstXAddr,
              name: name || hardware || `Cámara ${ip}`,
              hardware,
              urn,
              ptzHint,
            });
          }
        } catch (parseErr) {
          this.logger.debug(`Error parseando respuesta WS-Discovery: ${(parseErr as Error).message}`);
        }
      }

      const list = Array.from(foundMap.values());
      this.logger.log(`Escaneo WS-Discovery finalizado: ${list.length} dispositivo(s) encontrado(s).`);
      return list;
    } finally {
      Discovery.off('error', onDiscoveryError);
    }
  }

  /**
   * Conecta con una cámara ONVIF por IP/puerto y credenciales, y extrae
   * información del dispositivo, capacidades PTZ y URIs RTSP de cada perfil.
   */
  async inspectCamera(params: {
    host: string;
    port?: number;
    username?: string;
    password?: string;
  }): Promise<InspectedCameraResult> {
    const port = params.port && params.port > 0 ? Number(params.port) : 80;
    const host = params.host.trim();
    const username = params.username?.trim() || undefined;
    const password = params.password ?? undefined;

    this.logger.log(`Inspeccionando cámara ONVIF en ${host}:${port} (usuario: ${username || 'anónimo'})...`);

    const cam = new Onvif({
      hostname: host,
      port,
      username,
      password,
      timeout: 8000,
    });

    cam.on('warn', (err) => {
      this.logger.debug(`[ONVIF ${host}:${port}] Warn: ${err.message}`);
    });
    cam.on('error', (err) => {
      this.logger.debug(`[ONVIF ${host}:${port}] Error: ${err.message}`);
    });

    try {
      await cam.connect();

      const devInfo = await cam.device.getDeviceInformation().catch(() => null);
      const rawProfiles = cam.profiles?.length ? cam.profiles : await cam.media.getProfiles();

      const soportaPtz = Boolean(
        cam.uri?.ptz ||
          cam.capabilities?.PTZ?.XAddr ||
          rawProfiles.some((p) => Boolean(p.PTZConfiguration)),
      );

      const profiles: InspectedProfile[] = [];

      for (const p of rawProfiles) {
        if (!p.token) continue;
        try {
          const streamRes = await cam.media.getStreamUri({
            profileToken: p.token,
            protocol: 'RTSP',
            stream: 'RTP-Unicast',
          });

          let rtspUrl = streamRes?.uri || '';
          if (rtspUrl) {
            let overrideHost: string | undefined;
            try {
              const u = new URL(rtspUrl);
              if (!u.hostname || u.hostname === '127.0.0.1' || u.hostname === '0.0.0.0' || u.hostname === 'localhost') {
                overrideHost = host;
              }
            } catch {
              // ignore
            }

            rtspUrl = cam.rewriteUri(rtspUrl, {
              host: overrideHost,
              useCredentials: Boolean(username),
            });
          }

          const venc = p.videoEncoderConfiguration;
          const res = venc?.resolution;

          profiles.push({
            token: p.token,
            name: p.name || p.token,
            resolution: res ? `${res.width}x${res.height}` : 'Desconocida',
            encoding: venc?.encoding ? String(venc.encoding) : 'H264',
            fps: venc?.rateControl?.frameRateLimit ?? null,
            bitrate: venc?.rateControl?.bitrateLimit ?? null,
            rtspUrl,
            ptzSupported: Boolean(p.PTZConfiguration),
          });
        } catch (profileErr) {
          this.logger.warn(
            `No se pudo obtener StreamUri para perfil ${p.token} en ${host}:${port}: ${(profileErr as Error).message}`,
          );
        }
      }

      if (profiles.length === 0) {
        throw new Error('La cámara ONVIF conectó, pero no devolvió perfiles RTSP válidos.');
      }

      return {
        host,
        port,
        soportaPtz,
        deviceInfo: {
          manufacturer: devInfo?.manufacturer || '',
          model: devInfo?.model || '',
          firmwareVersion: devInfo?.firmwareVersion || '',
          serialNumber: devInfo?.serialNumber || '',
        },
        profiles,
      };
    } finally {
      await cam.close().catch(() => {});
    }
  }

  // ==================== FASE 2: CONTROL PTZ Y PRESETS ====================

  async ptzMove(cfg: OnvifDeviceConfig, velocity: { x?: number; y?: number; zoom?: number }): Promise<void> {
    await this.withRetryClient(cfg, async (entry) => {
      if (entry.ptzWatchdog) {
        clearTimeout(entry.ptzWatchdog);
        entry.ptzWatchdog = undefined;
      }

      const clamp = (v = 0) => Math.max(-1, Math.min(1, Number(v) || 0));
      const x = clamp(velocity.x);
      const y = clamp(velocity.y);
      const zoom = clamp(velocity.zoom);

      const wantsPanTilt = x !== 0 || y !== 0;
      const wantsZoom = zoom !== 0;

      if (!wantsPanTilt && !wantsZoom) return;

      // Enviar únicamente el vector del espacio soportado (nunca incluir <Zoom> si la cámara no tiene zoom)
      if (wantsZoom && !wantsPanTilt) {
        if (entry.ptzCaps.continuousZoom) {
          await entry.cam.ptz.continuousMove({
            profileToken: entry.profileToken,
            velocity: { zoom: { x: zoom } },
          });
        } else if (entry.ptzCaps.relativeZoom) {
          await entry.cam.ptz.relativeMove({
            profileToken: entry.profileToken,
            translation: { zoom: { x: zoom * 0.25 } },
          });
          return;
        } else {
          throw new Error('Esta cámara no soporta Zoom motorizado por ONVIF.');
        }
      } else {
        const vector: Record<string, any> = {};
        let usedContinuous = false;

        if (wantsPanTilt) {
          if (entry.ptzCaps.continuousPanTilt) {
            vector.panTilt = { x, y };
            usedContinuous = true;
          } else if (entry.ptzCaps.relativePanTilt) {
            await entry.cam.ptz.relativeMove({
              profileToken: entry.profileToken,
              translation: { panTilt: { x: x * 0.25, y: y * 0.25 } },
            });
            return;
          } else {
            throw new Error('Esta cámara no soporta movimiento Pan/Tilt por ONVIF.');
          }
        }

        if (wantsZoom && entry.ptzCaps.continuousZoom) {
          vector.zoom = { x: zoom };
        }

        if (usedContinuous) {
          await entry.cam.ptz.continuousMove({
            profileToken: entry.profileToken,
            velocity: vector,
          });
        }
      }

      // Watchdog de seguridad: detener automáticamente si el cliente pierde red o no envía stop
      entry.ptzWatchdog = setTimeout(() => {
        entry.cam.ptz
          .stop({
            profileToken: entry.profileToken,
            panTilt: entry.ptzCaps.continuousPanTilt,
            zoom: entry.ptzCaps.continuousZoom,
          })
          .catch(() => {});
        entry.ptzWatchdog = undefined;
      }, this.PTZ_WATCHDOG_MS);
    });
  }

  async ptzStop(cfg: OnvifDeviceConfig): Promise<void> {
    await this.withRetryClient(cfg, async (entry) => {
      if (entry.ptzWatchdog) {
        clearTimeout(entry.ptzWatchdog);
        entry.ptzWatchdog = undefined;
      }
      if (!entry.ptzCaps.continuousPanTilt && !entry.ptzCaps.continuousZoom) {
        return;
      }
      await entry.cam.ptz.stop({
        profileToken: entry.profileToken,
        panTilt: entry.ptzCaps.continuousPanTilt,
        zoom: entry.ptzCaps.continuousZoom,
      });
    });
  }

  async ptzGetPresets(cfg: OnvifDeviceConfig): Promise<Array<{ token: string; name: string }>> {
    return this.withRetryClient(cfg, async (entry) => {
      const list = await entry.cam.ptz.getPresets({ profileToken: entry.profileToken });
      return (list || []).map((p) => ({
        token: String(p.token),
        name: String(p.name || `Preset ${p.token}`),
      }));
    });
  }

  async ptzGotoPreset(cfg: OnvifDeviceConfig, presetToken: string): Promise<void> {
    await this.withRetryClient(cfg, async (entry) => {
      if (entry.ptzWatchdog) {
        clearTimeout(entry.ptzWatchdog);
        entry.ptzWatchdog = undefined;
      }
      await entry.cam.ptz.gotoPreset({
        profileToken: entry.profileToken,
        presetToken,
      });
    });
  }

  async ptzSetPreset(cfg: OnvifDeviceConfig, presetName: string): Promise<string> {
    return this.withRetryClient(cfg, async (entry) => {
      const token = await entry.cam.ptz.setPreset({
        profileToken: entry.profileToken,
        presetName,
      });
      return String(token);
    });
  }

  async ptzRemovePreset(cfg: OnvifDeviceConfig, presetToken: string): Promise<void> {
    await this.withRetryClient(cfg, async (entry) => {
      await entry.cam.ptz.removePreset({
        profileToken: entry.profileToken,
        presetToken,
      });
    });
  }

  async ptzGotoHome(cfg: OnvifDeviceConfig): Promise<void> {
    await this.withRetryClient(cfg, async (entry) => {
      if (entry.ptzWatchdog) {
        clearTimeout(entry.ptzWatchdog);
        entry.ptzWatchdog = undefined;
      }
      await entry.cam.ptz.gotoHomePosition({
        profileToken: entry.profileToken,
      });
    });
  }

  // ==================== FASE 3: SNAPSHOT, SYNC HORA, REBOOT Y EVENTOS ====================

  async getSnapshot(cfg: OnvifDeviceConfig): Promise<{ contentType: string; base64: string }> {
    return this.withRetryClient(cfg, async (entry) => {
      const snap = await entry.cam.media.getSnapshotUri({
        profileToken: entry.profileToken,
      });
      if (!snap?.uri) {
        throw new Error('La cámara no proporcionó una URL de Snapshot.');
      }

      let overrideHost: string | undefined;
      try {
        const u = new URL(snap.uri);
        if (!u.hostname || u.hostname === '127.0.0.1' || u.hostname === '0.0.0.0' || u.hostname === 'localhost') {
          overrideHost = cfg.host;
        }
      } catch {
        // ignore
      }

      const targetUrl = entry.cam.rewriteUri(snap.uri, {
        host: overrideHost,
        useCredentials: false,
      });

      const { buffer, contentType } = await this.fetchWithHttpAuth(
        targetUrl,
        cfg.username,
        cfg.password,
      );

      return {
        contentType: contentType || 'image/jpeg',
        base64: buffer.toString('base64'),
      };
    });
  }

  async syncDeviceTime(cfg: OnvifDeviceConfig): Promise<{ syncedAt: string }> {
    return this.withRetryClient(cfg, async (entry) => {
      const now = new Date();
      await entry.cam.setSystemDateAndTime({
        dateTime: now,
        dateTimeType: 'Manual',
        daylightSavings: false,
      });
      return { syncedAt: now.toISOString() };
    });
  }

  async rebootDevice(cfg: OnvifDeviceConfig): Promise<{ message: string }> {
    const cacheKey = this.buildCacheKey(cfg);
    return this.withRetryClient(cfg, async (entry) => {
      const msg = await entry.cam.device.systemReboot();
      if (entry.ptzWatchdog) clearTimeout(entry.ptzWatchdog);
      await entry.cam.close().catch(() => {});
      this.clientCache.delete(cacheKey);
      this.eventSubscriptions.delete(cacheKey);
      return { message: String(msg || 'Reinicio solicitado correctamente') };
    });
  }

  async toggleMotionEvents(cfg: OnvifDeviceConfig, enable: boolean): Promise<{ active: boolean }> {
    const cacheKey = this.buildCacheKey(cfg);
    if (!enable) {
      this.eventSubscriptions.delete(cacheKey);
      const existing = this.clientCache.get(cacheKey);
      if (existing) {
        existing.cam.removeAllListeners('event');
        await existing.cam.events?.globalSubscription?.unsubscribe?.().catch(() => {});
      }
      return { active: false };
    }

    const entry = await this.getClient(cfg, false);
    if (this.eventSubscriptions.has(cacheKey)) {
      return { active: true };
    }

    let lastMotionSent = 0;
    entry.cam.removeAllListeners('event');
    entry.cam.on('event', (msg) => {
      const topic = String(msg?.topic?._ || '');
      const lowerTopic = topic.toLowerCase();
      if (!lowerTopic.includes('motion')) return;

      const simpleItems = msg?.message?.message?.data?.simpleItem;
      const items = Array.isArray(simpleItems) ? simpleItems : simpleItems ? [simpleItems] : [];
      const motionItem = items.find((i: any) =>
        ['isMotion', 'State', 'LogicalState'].includes(String(i?.name || i?.$?.Name || '')),
      ) as any;
      const rawVal = motionItem?.value ?? motionItem?.$?.Value;
      const isMotion = rawVal === true || String(rawVal).toLowerCase() === 'true' || rawVal === 1;

      const now = Date.now();
      if (isMotion && now - lastMotionSent > 8000) {
        lastMotionSent = now;
        this.onMotionEvent?.({
          cameraId: cfg.cameraId,
          topic,
          isMotion: true,
          timestamp: new Date().toISOString(),
        });
      }
    });

    this.eventSubscriptions.add(cacheKey);
    return { active: true };
  }

  /**
   * Descarga binaria HTTP/HTTPS con soporte de Basic y Digest Auth (RFC 2617)
   * sin exponer credenciales en URLs.
   */
  private fetchWithHttpAuth(
    rawUrl: string,
    username?: string,
    password?: string,
  ): Promise<{ buffer: Buffer; contentType: string }> {
    const requestOnce = (headers: Record<string, string> = {}) =>
      new Promise<{ status: number; headers: http.IncomingHttpHeaders; buffer: Buffer }>((resolve, reject) => {
        const parsed = new URL(rawUrl);
        const lib = parsed.protocol === 'https:' ? https : http;
        const req = lib.request(
          {
            hostname: parsed.hostname,
            port: parsed.port || (parsed.protocol === 'https:' ? 443 : 80),
            path: `${parsed.pathname}${parsed.search}`,
            method: 'GET',
            headers,
            timeout: 8000,
            rejectUnauthorized: false,
          },
          (res) => {
            const chunks: Buffer[] = [];
            res.on('data', (c) => chunks.push(Buffer.isBuffer(c) ? c : Buffer.from(c)));
            res.on('end', () => {
              resolve({
                status: res.statusCode || 0,
                headers: res.headers,
                buffer: Buffer.concat(chunks),
              });
            });
          },
        );
        req.on('timeout', () => {
          req.destroy(new Error('Timeout descargando snapshot de la cámara'));
        });
        req.on('error', reject);
        req.end();
      });

    return (async () => {
      const first = await requestOnce();
      if (first.status >= 200 && first.status < 300) {
        return {
          buffer: first.buffer,
          contentType: String(first.headers['content-type'] || 'image/jpeg'),
        };
      }

      if (first.status !== 401 || !username) {
        throw new Error(`HTTP ${first.status} obteniendo snapshot de la cámara`);
      }

      const wwwAuth = String(first.headers['www-authenticate'] || '');
      let authHeader = '';

      if (wwwAuth.toLowerCase().startsWith('digest')) {
        const parseParam = (key: string) => {
          const m = wwwAuth.match(new RegExp(`${key}="([^"]+)"`, 'i'));
          return m ? m[1] : '';
        };
        const realm = parseParam('realm');
        const nonce = parseParam('nonce');
        const qop = parseParam('qop');
        const opaque = parseParam('opaque');
        const parsed = new URL(rawUrl);
        const uri = `${parsed.pathname}${parsed.search}`;
        const nc = '00000001';
        const cnonce = crypto.randomBytes(8).toString('hex');

        const md5 = (s: string) => crypto.createHash('md5').update(s).digest('hex');
        const ha1 = md5(`${username}:${realm}:${password || ''}`);
        const ha2 = md5(`GET:${uri}`);
        const response = qop
          ? md5(`${ha1}:${nonce}:${nc}:${cnonce}:auth:${ha2}`)
          : md5(`${ha1}:${nonce}:${ha2}`);

        const parts = [
          `username="${username}"`,
          `realm="${realm}"`,
          `nonce="${nonce}"`,
          `uri="${uri}"`,
          `response="${response}"`,
        ];
        if (qop) parts.push(`qop=auth`, `nc=${nc}`, `cnonce="${cnonce}"`);
        if (opaque) parts.push(`opaque="${opaque}"`);
        authHeader = `Digest ${parts.join(', ')}`;
      } else {
        authHeader = `Basic ${Buffer.from(`${username}:${password || ''}`).toString('base64')}`;
      }

      const second = await requestOnce({ Authorization: authHeader });
      if (second.status >= 200 && second.status < 300) {
        return {
          buffer: second.buffer,
          contentType: String(second.headers['content-type'] || 'image/jpeg'),
        };
      }
      throw new Error(`Autenticación rechazada (${second.status}) al obtener snapshot`);
    })();
  }

  async onModuleDestroy() {
    clearInterval(this.cleanupTimer);
    for (const entry of this.clientCache.values()) {
      if (entry.ptzWatchdog) clearTimeout(entry.ptzWatchdog);
      await entry.cam.close().catch(() => {});
    }
    this.clientCache.clear();
    this.eventSubscriptions.clear();
  }
}
