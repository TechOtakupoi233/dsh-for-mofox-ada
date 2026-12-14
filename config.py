"""DSH Adapter 插件配置。"""

from __future__ import annotations

from typing import ClassVar, Literal

from src.app.plugin_system.base import BaseConfig, Field, SectionBase, config_section


class DshBridgeConfig(BaseConfig):
    """定义 DSH 桥接、运行时与 HTTP 暴露策略。"""

    name: ClassVar[str] = "config"
    description: ClassVar[str] = "Neo-MoFox 与 DeepSeek Harness 桥接配置"

    @config_section("bridge")
    class BridgeSection(SectionBase):
        """DSH 进程与协议配置。"""

        enabled: bool = Field(default=True, description="是否启用 DSH 桥接")
        dsh_command: str = Field(default="dsh", description="DSH 可执行命令或绝对路径")
        dsh_home: str = Field(default="~/.dsh", description="DSH_HOME 数据目录")
        default_workspace: str = Field(default=".", description="DSH 默认工作目录")
        web_base_url: str = Field(
            default="http://127.0.0.1:18948",
            description="DSH Web profile 的根地址",
        )
        protocol_mode: Literal["auto", "legacy", "modern"] = Field(
            default="auto",
            description="DSH Web 协议代际：auto 自动探测、legacy 0.1.0-rc 或 modern 0.1.2+",
        )
        web_token: str = Field(
            default="",
            description="modern DSH Web 进程 token（dsh web 输出 URL 中 ?token= 的值）；"
            "留空时由自动启动的 Web 进程输出中提取",
        )
        adopt_external_web: bool = Field(
            default=True,
            description="发现已运行的 DSH Web 时是否接管它"
            "（true=接管并纳入 MoFox 生命周期管理；false=仅复用不接管）",
        )
        attach_manage_lifecycle: bool = Field(
            default=True,
            description="接管外部 DSH 进程时的默认生命周期策略："
            "true=MoFox 关闭时随行终止（防孤儿占用端口）；"
            "false=MoFox 关闭后保留该进程。"
            "对 adopt_external_web 接管、孤儿接管与 process_attach 操作同时生效；"
            "process_attach 可用 manage_lifecycle 参数逐次覆盖",
        )
        auto_start_web: bool = Field(
            default=True,
            description="连接失败时是否自动启动 Web profile",
        )
        web_start_timeout_seconds: float = Field(
            default=30.0,
            gt=0,
            description="等待 Web profile 就绪的秒数",
        )
        start_event_streams: bool = Field(
            default=True,
            description="是否自动订阅 mux 与 host 事件流",
        )
        default_timeout_seconds: float = Field(
            default=300.0,
            gt=0,
            description="CLI 与 HTTP 操作的默认超时",
        )
        max_timeout_seconds: float = Field(
            default=3600.0,
            gt=0,
            description="外部调用允许指定的最大超时",
        )
        max_response_bytes: int = Field(
            default=8 * 1024 * 1024,
            gt=0,
            description="单次 HTTP、CLI 或文件读取最大保留字节数",
        )
        process_output_bytes: int = Field(
            default=4 * 1024 * 1024,
            gt=0,
            description="每个长期进程保留的输出字节数",
        )
        event_buffer_size: int = Field(
            default=2000,
            gt=0,
            description="每条 DSH 事件流保留的消息数量",
        )
        allow_arbitrary_data_paths: bool = Field(
            default=False,
            description="是否允许直接读取 DSH_HOME 之外的文件",
        )
        allow_sensitive_data: bool = Field(
            default=False,
            description="是否允许直接读取 DSH 凭据存储文件",
        )

    @config_section("router")
    class RouterSection(SectionBase):
        """MoFox HTTP Router 的访问策略。"""

        enabled: bool = Field(default=True, description="是否暴露桥接 HTTP API")
        shared_token: str = Field(
            default="",
            description="远程请求必须提供的 X-DSH-Bridge-Token",
        )
        allow_remote_without_token: bool = Field(
            default=False,
            description="是否允许无令牌远程访问高权限桥接接口",
        )

    @config_section("mutual_control")
    class MutualControlSection(SectionBase):
        """限制 DSH 主动通过 Neo-MoFox 发送消息的双向控制接口。"""

        enabled: bool = Field(
            default=False,
            description="启用后允许已安装 DSH 侧 MoFox 工具通过 Router 发送消息",
        )
        allowed_platforms: list[str] = Field(
            default_factory=list,
            description="允许 DSH 发送消息的平台白名单；留空表示允许所有已注册平台",
        )
        max_text_characters: int = Field(
            default=12000,
            gt=0,
            description="DSH 单次发送文本的最大字符数",
        )

    @config_section("llm")
    class LlmSection(SectionBase):
        """LLM 可见组件配置。"""

        expose_tools: bool = Field(default=True, description="是否向 LLM 注册查询工具")
        expose_actions: bool = Field(default=True, description="是否向 LLM 注册操作动作")
        max_result_characters: int = Field(
            default=30000,
            gt=0,
            description="Tool、Action 与 Command 返回文本最大字符数",
        )

    @config_section("interaction")
    class InteractionSection(SectionBase):
        """DSH Web session 的结构化交互与事件投递策略。"""

        enabled: bool = Field(default=True, description="是否启用原生 DSH Transport Adapter")
        approval_policy: Literal["ask", "autonomous", "reject"] = Field(
            default="ask",
            description="审批策略：ask、autonomous 或 reject",
        )
        progress_delivery: Literal["aggregate", "immediate", "critical_only"] = Field(
            default="immediate",
            description="DSH 进度投递方式；immediate 逐条转发全部事件，aggregate 聚合普通进度",
        )
        progress_window_seconds: float = Field(
            default=2.0,
            gt=0,
            description="aggregate 模式下的进度聚合窗口秒数",
        )
        max_event_text_characters: int = Field(
            default=12000,
            gt=0,
            description="单条渲染 DSH 事件的最大文本字符数",
        )
        persist_pending_requests: bool = Field(
            default=True,
            description="是否持久化 pending question 与 approval 请求",
        )
        subscription_scope: Literal["all", "mofox_initiated"] = Field(
            default="all",
            description="事件订阅范围：all 接受全部 DSH session 事件；"
            "mofox_initiated 仅接受 MoFox 侧主动发起"
            "（session.create / session.fork / session.prompt / subagent.prompt）"
            "的 session，"
            "用户在 DSH Web UI 直接新建对话的会话不再映射为 MoFox 流",
        )

    @config_section("stream_lifecycle")
    class StreamLifecycleSection(SectionBase):
        """DSH 消息流的自动清理策略。"""

        enabled: bool = Field(
            default=True,
            description="是否自动移除长期无更新的 platform=dsh 私聊流",
        )
        idle_hours: float = Field(
            default=24.0,
            gt=0,
            description="判定「无更新」的小时数（按 ChatStreams.last_active_time 真实值）",
        )
        sweep_interval_minutes: float = Field(
            default=60.0,
            gt=0,
            description="巡检间隔分钟数",
        )
        first_sweep_delay_seconds: float = Field(
            default=30.0,
            gt=0,
            description="启动后首轮巡检的等待秒数；"
            "保持较小值可避免重启后闲置流多等一个完整间隔",
        )
        delete_messages: bool = Field(
            default=True,
            description="移除流时是否连同该流的历史消息一起删除；"
            "false 时仅删除流记录、保留 Messages 表中的消息",
        )
        destroy_after_turn_end: bool = Field(
            default=False,
            description="收到 turn/end 后是否立即销毁该 session 的消息流；"
            "开启后不再等待 idle_hours 超时",
        )
        destroy_delay_seconds: float = Field(
            default=0.0,
            ge=0,
            description="turn/end 后销毁流的延迟秒数；0 表示立即销毁。"
            "仅在 destroy_after_turn_end 开启时生效",
        )
        summarize_before_destroy: bool = Field(
            default=True,
            description="销毁流之前是否生成并保留一份会话摘要（写入插件存储）；"
            "关闭后销毁即彻底丢弃上下文",
        )
        summary_max_characters: int = Field(
            default=2000,
            gt=0,
            description="会话摘要的最大字符数",
        )

    bridge: BridgeSection = Field(default_factory=BridgeSection)
    router: RouterSection = Field(default_factory=RouterSection)
    llm: LlmSection = Field(default_factory=LlmSection)
    interaction: InteractionSection = Field(default_factory=InteractionSection)
    mutual_control: MutualControlSection = Field(default_factory=MutualControlSection)
    stream_lifecycle: StreamLifecycleSection = Field(
        default_factory=StreamLifecycleSection
    )
