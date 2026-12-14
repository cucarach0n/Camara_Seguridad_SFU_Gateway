import { Module } from '@nestjs/common';
import { AppController } from './app.controller';
import { AppService } from './app.service';
import { FfmpegStreamerService } from './ffmpeg-streamer.service';
import { GatewaySignalingService } from './gateway-signaling.service';
import { OnvifService } from './onvif.service';
import { AiDetectorService } from './ai/ai-detector.service';

@Module({
  imports: [],
  controllers: [AppController],
  providers: [
    AppService,
    AiDetectorService,
    FfmpegStreamerService,
    GatewaySignalingService,
    OnvifService,
  ],
})
export class AppModule { }

