# -*- coding: utf-8 -*-
"""语音消息的本地语音识别：SILK 解码 -> PCM -> faster-whisper 转写。"""

import asyncio
import logging
import os

log = logging.getLogger(__name__)


class VoiceTranscriber:
    """将微信语音（SILK v3）转写为文字。

    依赖 pysilk（SILK 解码，项目已包含）和 faster-whisper。
    模型首次使用时加载，全程在独立线程执行，不阻塞事件循环。
    """

    def __init__(self, model_name: str = "small", model_dir: str = ""):
        self.model_name = model_name or "small"
        self.model_dir = model_dir or None
        self._model = None
        self._lock = asyncio.Lock()

    def _ensure_model(self):
        if self._model is None:
            os.environ.setdefault("HF_ENDPOINT", "https://hf-mirror.com")
            from faster_whisper import WhisperModel

            # 优先使用本地目录中的模型，避免联网下载
            local = None
            if self.model_dir:
                cand = os.path.join(self.model_dir, "faster-whisper-" + self.model_name)
                if os.path.isfile(os.path.join(cand, "model.bin")):
                    local = cand
            source = local or self.model_name
            log.info("loading whisper model: %s", source)
            self._model = WhisperModel(
                source, device="cpu", compute_type="int8", download_root=self.model_dir
            )
            log.info("whisper model ready: %s", source)

    def _transcribe_sync(self, silk_bytes: bytes) -> str:
        import audioop

        import numpy as np
        import pysilk

        pcm24 = pysilk.decode(silk_bytes)  # SILK -> 24kHz s16le mono PCM
        pcm16 = audioop.ratecv(pcm24, 2, 1, 24000, 16000, None)[0]
        audio = np.frombuffer(pcm16, dtype=np.int16).astype(np.float32) / 32768.0
        segments, _ = self._model.transcribe(
            audio,
            language="zh",
            beam_size=5,
            vad_filter=True,
            initial_prompt="以下是普通话的句子，使用简体中文。",
        )
        return "".join(seg.text for seg in segments).strip()

    async def transcribe_silk(self, silk_bytes: bytes) -> str:
        async with self._lock:
            await asyncio.to_thread(self._ensure_model)
            return await asyncio.to_thread(self._transcribe_sync, silk_bytes)
