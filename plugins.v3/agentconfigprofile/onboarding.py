"""供应商预设、协议选择及发现密钥的端点绑定。"""

import hashlib
import re
from typing import NamedTuple
from urllib.parse import urlsplit


class Preset(NamedTuple):
    """使用宿主支持的上游协议，目录不可用时也能直接填写模型。"""

    title: str
    url: str
    provider: str = "openai"


_PRESETS = {
    "openai": Preset("OpenAI", "https://api.openai.com/v1"),
    "deepseek": Preset("DeepSeek", "https://api.deepseek.com", "deepseek"),
    "anthropic": Preset("Anthropic Claude", "https://api.anthropic.com/v1", "anthropic"),
    "gemini": Preset("Google Gemini · OpenAI 兼容", "https://generativelanguage.googleapis.com/v1beta/openai"),
    "openrouter": Preset("OpenRouter", "https://openrouter.ai/api/v1"),
    "qwen": Preset("阿里云百炼 · 中国内地", "https://dashscope.aliyuncs.com/compatible-mode/v1"),
    "qwen-intl": Preset("阿里云百炼 · 国际", "https://dashscope-intl.aliyuncs.com/compatible-mode/v1"),
    "siliconflow": Preset("硅基流动", "https://api.siliconflow.cn/v1"),
    "zhipu": Preset("智谱 GLM", "https://open.bigmodel.cn/api/paas/v4"),
    "zai": Preset("Z.AI", "https://api.z.ai/api/paas/v4"),
    "moonshot": Preset("月之暗面 Kimi", "https://api.moonshot.cn/v1"),
    "minimax": Preset("MiniMax · Anthropic 兼容", "https://api.minimaxi.com/anthropic/v1", "anthropic"),
    "mimo": Preset("小米 MiMo", "https://api.xiaomimimo.com/v1"),
    "volcengine": Preset("火山方舟", "https://ark.cn-beijing.volces.com/api/v3"),
    "qianfan": Preset("百度千帆", "https://qianfan.baidubce.com/v2"),
    "tencent": Preset("腾讯云 TokenHub", "https://tokenhub.tencentmaas.com/v1"),
    "jdcloud": Preset("京东云", "https://modelservice.jdcloud.com/v1"),
    "modelscope": Preset("魔搭 ModelScope", "https://api-inference.modelscope.cn/v1"),
    "qiniu": Preset("七牛云", "https://api.qnaigc.com/v1"),
    "jiekou": Preset("接口 AI", "https://api.jiekou.ai/openai"),
    "groq": Preset("Groq", "https://api.groq.com/openai/v1"),
    "xai": Preset("xAI Grok", "https://api.x.ai/v1"),
    "mistral": Preset("Mistral AI", "https://api.mistral.ai/v1"),
    "together": Preset("Together AI", "https://api.together.xyz/v1"),
    "github": Preset("GitHub Models", "https://models.github.ai/inference"),
    "nvidia": Preset("NVIDIA NIM", "https://integrate.api.nvidia.com/v1"),
    "fireworks": Preset("Fireworks AI", "https://api.fireworks.ai/inference/v1"),
    "huggingface": Preset("Hugging Face", "https://router.huggingface.co/v1"),
    "poe": Preset("Poe", "https://api.poe.com/v1"),
    "opencode": Preset("OpenCode Zen", "https://opencode.ai/zen/v1"),
    "ollama-cloud": Preset("Ollama Cloud", "https://ollama.com/v1"),
    "ollama": Preset("Ollama · 本机 11434", "http://127.0.0.1:11434/v1"),
    "lmstudio": Preset("LM Studio · 本机 1234", "http://127.0.0.1:1234/v1"),
}


def _digest(value: str) -> str:
    return hashlib.sha256(value.encode()).hexdigest()


def _local_url(url: str) -> bool:
    return urlsplit(url or "").hostname in ("127.0.0.1", "localhost", "::1")


class OnboardingMixin:
    """预设接入与手动发现共用同一套保存和切换逻辑。"""

    _PRESETS = _PRESETS
    _PRESET_OPTIONS = tuple((value, item.title) for value, item in _PRESETS.items())
    _PROTOCOL_OPTIONS = (("auto", "自动识别"), ("manual", "按下方探测协议"),
                         ("openai", "OpenAI 兼容"), ("chat_completions", "OpenAI Chat Completions"),
                         ("responses", "OpenAI Responses"), ("anthropic", "Anthropic Messages"),
                         ("deepseek", "DeepSeek"))

    def _bind_discovery_key(self, *, explicit=False):
        """表单会回传原密码。地址改变而密钥没变时清空，要求重新填写。"""
        key = self._discover_api_key
        endpoint = self._discover_base_url or self._identity_text(self._settings.LLM_BASE_URL)
        self._bound_discovery_url = endpoint
        binding = self.get_data("discovery_binding") or {}
        if not isinstance(binding, dict):
            binding = {}
        if not key:
            return
        new = {"endpoint": _digest(endpoint), "key": _digest(key)}
        if not explicit and binding.get("key") == new["key"] and binding != new:
            # 保留原摘要，重试或另一个旧标签页不能把同一密钥重新绑定到其他地址。
            self._discover_api_key = ""
            return
        if new != binding:
            self.save_data("discovery_binding", new)

    def _onboard(self, config: dict) -> str:
        """接入时只接受本次填写的密钥。只有固定本机预设允许使用占位值。"""
        preset = self._PRESETS.get(self._identity_text(config.get("onboard_preset")))
        if not preset:
            return "接入失败：请选择供应商预设"
        key = self._identity_text(config.get("onboard_key"))
        if not key:
            if not _local_url(preset.url):
                return "接入失败：请填写该供应商的 API Key"
            # SDK 要求非空，避开 local 等常见模型名前缀，防止脱敏误改模板内容。
            key = "mp-switch-loopback-placeholder-v1"
        model = self._identity_text(config.get("onboard_model"))
        if model and not self._include_credentials:
            return "接入失败：指定模型接入需启用保存 API Key，或留空模型仅发现目录"
        if model and (len(model) > 512 or any(ch.isspace() for ch in model)):
            return "接入失败：请填写一个有效的模型 ID"
        with self._apply_lock, self._lock:
            if not model and self._load_discovery().get("status") == "running":
                return "探测正在进行中，请稍后刷新查看结果"
            self._discover_base_url = preset.url
            self._discover_api_key = key if self._include_credentials else ""
            self._discover_protocol = preset.provider
            self._bind_discovery_key(explicit=True)
            if not model:
                return self._start_discovery(preset.url, key)
            _, _, name = self._save_discovered([(preset.provider, {"id": model})], preset.url, key)
            if self._mode_active() != "direct":
                return f"已接入 [{name}]，保留当前代理模式，请在详情页选择路由或聚合成员"
            profile = self._find_by_name(self._load_profiles(), name)
            return self._do_apply(profile["id"])

    def _discovery_providers(self, url: str) -> list[str]:
        """优先手选协议和旧版子集。未知地址保持旧版多协议探测。"""
        choice = getattr(self, "_discover_protocol", "auto")
        if choice in ("chat_completions", "responses"):
            return ["openai"]
        if choice in ("openai", "anthropic", "deepseek"):
            return [choice]
        selected = self._discover_providers
        if choice == "manual" or set(selected) != set(self._DISCOVER_PROVIDERS):
            return selected
        parsed = urlsplit(url)
        path = parsed.path.rstrip("/")
        if parsed.hostname == "api.anthropic.com" or path.endswith(("/messages", "/anthropic", "/anthropic/v1")):
            return ["anthropic"]
        if parsed.hostname == "api.deepseek.com":
            return ["deepseek"]
        if (path.endswith(("/chat/completions", "/responses", "/api/chat", "/api/tags", "/api/generate"))
                or parsed.hostname == "generativelanguage.googleapis.com"
                or any(item.url == url.rstrip("/") for item in self._PRESETS.values())):
            return ["openai"]
        return selected

    @classmethod
    def _provider_url(cls, provider: str, url: str) -> str:
        """Gemini 和 Ollama 的兼容接口仅改写已识别路径，不改变原始主机。"""
        if provider == "openai" and url and not any(ch in url for ch in "?#"):
            parsed = urlsplit(url)
            path = parsed.path.rstrip("/")
            if parsed.hostname == "generativelanguage.googleapis.com" and re.fullmatch(
                    r"(?:/v1(?:beta)?(?:/models(?:/[^/]+:(?:streamGenerateContent|generateContent))?)?)?", path):
                return parsed._replace(path="/v1beta/openai").geturl()
            if re.search(r"/api/(?:chat|tags|generate)$", path):
                return parsed._replace(path=path.rsplit("/api/", 1)[0] + "/v1").geturl()
            if not path and _local_url(url) and parsed.port in (11434, 1234):
                return parsed._replace(path="/v1").geturl()
        return cls._api_base(url)

    def _detected_protocol(self, url: str) -> str:
        choice = getattr(self, "_discover_protocol", "auto")
        if choice in ("chat_completions", "responses"):
            return choice
        endpoint = urlsplit(url or "")
        if endpoint.path.rstrip("/").endswith("/responses"):
            return "responses"
        if (endpoint.hostname == "generativelanguage.googleapis.com"
                or endpoint.path.rstrip("/").endswith(("/chat/completions", "/api/chat", "/api/generate", "/api/tags"))
                or (_local_url(url) and endpoint.port in (11434, 1234))):
            return "chat_completions"
        return ""
