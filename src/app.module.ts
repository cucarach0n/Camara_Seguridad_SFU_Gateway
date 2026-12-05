import { Module } from '@nestjs/common';
import { AppController } from './app.controller';
import { AppService } from './app.service';
import { FfmpegStreamerService } from './ffmpeg-streamer.service';
import { GatewaySignalingService } from './gateway-signaling.service';
import { AiDetectorService } from './ai/ai-detector.service';

@Module({
  imports: [],
  controllers: [AppController],
  providers: [
    AppService,
    AiDetectorService,
    FfmpegStreamerService,
    GatewaySignalingService,
  ],
})
export class AppModule {}

