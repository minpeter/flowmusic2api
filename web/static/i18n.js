/* FlowMusic2API Dashboard i18n & Theme (English / Korean / Chinese + Dark Mode)
 * Self-hosted, zero-dependency DOM + Dialog + MutationObserver translator and theme manager.
 */
(function () {
  'use strict';

  const STORAGE_KEY = 'fm_lang';
  const SUPPORTED = ['ko', 'en', 'zh'];
  const THEME_STORAGE_KEY = 'fm_theme';
  const THEMES = ['light', 'dark'];
  const CJK_RE = /[\u4e00-\u9fff]/;

  // Format: "Chinese source": ["English", "한국어"]
  const DICT = {
    // ── Page titles ─────────────────────────────────────────────
    '登录 - FlowMusic2API': ['Sign In - FlowMusic2API', '로그인 - FlowMusic2API'],
    '管理控制台 - FlowMusic2API': ['Admin Console - FlowMusic2API', '관리 콘솔 - FlowMusic2API'],
    'FlowMusic2API 模型测试 - 创作工作台': ['FlowMusic2API Studio & Model Test', 'FlowMusic2API 스튜디오 & 모델 테스트'],
    'FlowMusic2API 游客创作空间': ['FlowMusic2API Guest Studio', 'FlowMusic2API 게스트 스튜디오'],

    // ── Login page ──────────────────────────────────────────────
    '管理员控制台与音乐工作台': ['Admin Console & Music Studio', '관리자 콘솔 및 음악 스튜디오'],
    '管理员账号': ['Admin Username', '관리자 계정'],
    '管理员密码': ['Admin Password', '관리자 비밀번호'],
    '请输入密码': ['Enter password', '비밀번호를 입력하세요'],
    '登录控制台': ['Sign In', '콘솔 로그인'],
    '正在登录...': ['Signing in...', '로그인 중...'],
    '进入创作工作台': ['Open Music Studio', '음악 스튜디오 열기'],
    '游客体验': ['Guest Studio', '게스트 체험'],

    // ── Guest page ──────────────────────────────────────────────
    '游客创作空间': ['Guest Studio', '게스트 스튜디오'],
    '个人剩余': ['Your quota', '개인 잔여'],
    '· 全局剩余': ['· Global remaining', '· 전체 잔여'],
    '完整工作台': ['Full Studio', '전체 스튜디오'],
    '管理员登录': ['Admin Sign In', '관리자 로그인'],
    '生成台参数配置': ['Generation Settings', '생성 파라미터 설정'],
    '准备就绪': ['Ready', '준비 완료'],
    'AI 作曲模型': ['AI Music Model', 'AI 작곡 모델'],
    '快捷风格灵感': ['Quick Style Presets', '빠른 스타일 프리셋'],
    '音乐描述与歌词思路': ['Music Prompt & Lyrics Idea', '음악 설명 및 가사 아이디어'],
    '一首中文可爱猫猫电子流行歌曲，女声，轻快，副歌抓耳，歌词围绕夜晚的猫咪派对': [
      'An upbeat electropop song with bright female vocals and a catchy chorus about a midnight rooftop party',
      '경쾌하고 사랑스러운 여성 보컬의 일렉트로 팝, 중독성 있는 후렴구, 밤하늘의 고양이 파티를 담은 노래',
    ],
    '生成音乐': ['Generate Music', '음악 생성'],
    '清空': ['Clear', '지우기'],
    '使用说明': ['How it works', '사용 안내'],
    '：无需填写 API Key，提交后直接调用服务端账号池生成真实音乐（支持 Lyria 4 与 Lyria 3.5），自动返回音频、封面与歌词。': [
      ': No API key required. Requests use the server account pool (Lyria 4 & Lyria 3.5) and automatically return audio, cover art, and lyrics.',
      ': API 키 없이 바로 사용할 수 있습니다. 서버 계정 풀(Lyria 4 & Lyria 3.5)로 실제 음악을 생성하고 오디오, 커버, 가사를 자동으로 반환합니다.',
    ],
    '实时试听与频谱': ['Live Player & Visualizer', '실시간 재생 및 스펙트럼'],
    '播放器就绪': ['Player ready', '플레이어 준비됨'],
    '等待你的第一首作品': ['Waiting for your first track', '첫 번째 트랙을 생성해 보세요'],
    '输入风格描述点击生成，FlowMusic 将输出完整音频与歌词。': [
      'Describe a style and click Generate — FlowMusic will create a full track with audio and lyrics.',
      '원하는 스타일을 입력하고 생성을 누르면 FlowMusic이 전체 오디오와 가사를 생성합니다.',
    ],
    '生成完成后点击播放': ['Click play once generated', '생성 완료 후 재생을 누르세요'],
    '下载音频': ['Download Audio', '오디오 다운로드'],
    '正在连接上游生成音乐...': ['Connecting upstream to generate music...', '업스트림에 연결하여 음악을 생성하는 중...'],
    '歌词与编排': ['Lyrics & Arrangement', '가사 및 편곡'],
    '生成完成后这里会展示歌词与结构...': [
      'Lyrics and song structure will appear here once generated...',
      '생성이 완료되면 여기에 가사와 곡 구조가 표시됩니다...',
    ],
    '本次创作历史': ['Session History', '이번 세션 기록'],
    '暂无生成历史': ['No tracks generated yet', '생성 기록이 없습니다'],
    '响应详情': ['Response Details', '응답 상세'],
    'AI 音乐生成': ['AI Music Generation', 'AI 음악 생성'],
    'Lyria 4 最新旗舰模型（最高 5 分钟）': ['Lyria 4 flagship model (up to 5 min)', 'Lyria 4 최신 플래그십 모델 (최대 5분)'],
    'Lyria 4 最新旗舰模型（48kHz，最高 5 分钟）': ['Lyria 4 flagship model (48kHz, up to 5 min)', 'Lyria 4 최신 플래그십 모델 (48kHz, 최대 5분)'],
    'Lyria 4 快速编排模式': ['Lyria 4 fast arrangement mode', 'Lyria 4 고속 편곡 모드'],
    'Lyria 4 快速编排模式（producer:fast）': ['Lyria 4 fast arrangement mode (producer:fast)', 'Lyria 4 고속 편곡 모드 (producer:fast)'],
    'Lyria 3.5 经典旗舰模型': ['Lyria 3.5 classic flagship model', 'Lyria 3.5 클래식 플래그십 모델'],
    'Lyria 3.5 经典旗舰模型（48kHz，最高 4 分钟）': ['Lyria 3.5 classic flagship model (48kHz, up to 4 min)', 'Lyria 3.5 클래식 플래그십 모델 (48kHz, 최대 4분)'],
    'Lyria 3.5 快速编排模式（producer:fast）': ['Lyria 3.5 fast arrangement mode (producer:fast)', 'Lyria 3.5 고속 편곡 모드 (producer:fast)'],
    'Lyria 3 Pro 深度作曲': ['Lyria 3 Pro deep composition', 'Lyria 3 Pro 심층 작곡'],
    '90年代城市流行': ['90s City Pop', '90년대 시티팝'],
    '深夜爵士微醺': ['Late-Night Jazz', '심야 재즈'],
    '赛博朋克合成波': ['Cyberpunk Synthwave', '사이버펑크 신스웨이브'],
    '午后治愈Lo-fi': ['Chill Lo-fi Beats', '오후의 힐링 Lo-fi'],
    '史诗交响乐章': ['Epic Orchestral', '웅장한 오케스트라'],
    '轻快日系和风': ['Upbeat J-Pop', '경쾌한 J-Pop'],
    '可爱猫咪电音': ['Cute Electropop', '귀여운 일렉트로 팝'],
    '极简温暖钢琴': ['Minimal Warm Piano', '미니멀 따뜻한 피아노'],
    '游客模式未开启': ['Guest mode disabled', '게스트 모드 비활성화'],
    '管理员尚未开启游客试用页，请登录管理后台开启或使用 /test 工作台。': [
      'Guest mode is currently disabled. Sign in to the Admin Console to enable it or use the /test Studio.',
      '관리자가 게스트 체험 페이지를 활성화하지 않았습니다. 관리 콘솔에 로그인해 켜거나 /test 스튜디오를 이용하세요.',
    ],
    '配置加载失败': ['Failed to load config', '설정 로드 실패'],
    '离线默认配置': ['Offline defaults', '오프라인 기본 설정'],
    '服务端配置暂不可用，已加载内置默认模型': [
      'Server config unavailable — built-in default models loaded',
      '서버 설정을 불러올 수 없어 기본 모델을 불러왔습니다',
    ],
    '连接服务后即可直接生成音乐。': [
      'Reconnect when the server is ready to generate tracks.',
      '서버가 연결되면 바로 음악을 생성할 수 있습니다.',
    ],
    '重新连接': ['Retry', '다시 시도'],
    '连接中...': ['Retrying...', '재연결 중...'],
    '请先输入音乐描述': ['Please enter a music prompt first', '먼저 음악 설명을 입력하세요'],
    '正在提交生成请求...': ['Submitting generation request...', '생성 요청을 전송하는 중...'],
    '生成中': ['Generating', '생성 중'],
    '生成完成': ['Completed', '생성 완료'],
    '生成失败': ['Generation failed', '생성 실패'],
    '正在播放': ['Playing', '재생 중'],
    '已暂停': ['Paused', '일시 정지'],

    // ── Manage: Navigation & Header ─────────────────────────────
    '核心管理': ['Core Management', '핵심 관리'],
    'Token 账号池': ['Token Accounts', '토큰 계정 풀'],
    'Token 账号池管理': ['Token Account Pool', '토큰 계정 풀 관리'],
    '请求日志': ['Request Logs', '요청 로그'],
    '请求任务日志': ['Request & Task Logs', '요청 및 작업 로그'],
    '创作工作台': ['Music Studio', '음악 스튜디오'],
    'FlowMusic 创作工作台': ['FlowMusic Creative Studio', 'FlowMusic 크리에이티브 스튜디오'],
    '9 模块': ['9 Modules', '9개 모듈'],
    '系统运维': ['System & Operations', '시스템 운영'],
    '系统配置': ['System Settings', '시스템 설정'],
    '系统运行配置': ['System Configuration', '시스템 운영 설정'],
    '音乐工作台': ['Music Studio', '음악 스튜디오'],
    '独立工作台': ['Standalone Studio', '독립 스튜디오'],
    '游客体验页': ['Guest Page', '게스트 페이지'],
    '新窗口打开工作台': ['Open Studio in New Tab', '새 창으로 스튜디오 열기'],
    '退出': ['Sign Out', '로그아웃'],
    '退出登录': ['Sign Out', '로그아웃'],
    '管理控制台': ['Admin Console', '관리 콘솔'],

    // ── Manage: KPI & Token Table ───────────────────────────────
    'Token 总数': ['Total Tokens', '전체 토큰'],
    '活跃 Token': ['Active Tokens', '활성 토큰'],
    '今日歌曲 / 总歌曲': ['Tracks Today / Total', '오늘 생성 / 누적 트랙'],
    '今日错误 / 总错误': ['Errors Today / Total', '오늘 오류 / 누적 오류'],
    'Token 列表': ['Token List', '토큰 목록'],
    '自动刷新AT': ['Auto-refresh AT', 'AT 자동 갱신'],
    '刷新': ['Refresh', '새로고침'],
    '刷新数据': ['Refresh data', '데이터 새로고침'],
    '导出': ['Export', '내보내기'],
    '导出所有Token': ['Export all tokens', '모든 토큰 내보내기'],
    '导入': ['Import', '가져오기'],
    '导入Token': ['Import Tokens', '토큰 가져오기'],
    '导入 Token': ['Import Tokens', '토큰 가져오기'],
    '新增': ['Add', '추가'],
    '添加 Token': ['Add Token', '토큰 추가'],
    '邮箱': ['Email', '이메일'],
    '状态': ['Status', '상태'],
    'Bearer 过期': ['Bearer Expiry', 'Bearer 만료'],
    '余额': ['Credits', '잔액'],
    '套餐': ['Plan', '플랜'],
    '歌曲': ['Tracks', '트랙'],
    '错误': ['Errors', '오류'],
    '备注': ['Note', '메모'],
    '操作': ['Actions', '작업'],
    '启用': ['Active', '활성'],
    '禁用': ['Disabled', '비활성'],
    '已过期': ['Expired', '만료됨'],
    '未知': ['Unknown', '알 수 없음'],
    '无': ['None', '없음'],
    '刷新AT': ['Refresh AT', 'AT 갱신'],
    '同步订阅': ['Sync Plan', '구독 동기화'],
    '详情': ['Details', '상세'],
    '删除': ['Delete', '삭제'],
    '点击刷新余额': ['Click to refresh credits', '클릭하여 잔액 새로고침'],

    // ── Manage: Add / Edit / Import Modals ──────────────────────
    '编辑 Token': ['Edit Token', '토큰 편집'],
    '添加方式': ['Add Method', '추가 방식'],
    'Cookie 协议刷新': ['Cookie Refresh', '쿠키 프로토콜 갱신'],
    'Bearer 直连': ['Direct Bearer', 'Bearer 직접 연결'],
    '- 自动刷新 Bearer 时必填': ['- Required for auto-refresh', '- Bearer 자동 갱신 시 필수'],
    '- Bearer 直连模式必填': ['- Required for direct Bearer', '- Bearer 직접 연결 모드 필수'],
    '- 可选': ['- Optional', '- 선택 사항'],
    '- 可选兜底': ['- Optional fallback', '- 선택적 백업'],
    '- 仅存档': ['- Archive only', '- 보관 전용'],
    '请输入 Supabase refresh token；也可直接在 at/access_token 字段导入 Bearer': [
      'Enter Supabase refresh token (or import Bearer directly via at/access_token)',
      'Supabase refresh token을 입력하세요 (또는 JSON의 at/access_token 필드로 Bearer 직접 가져오기)',
    ],
    '填写 Supabase refresh token 后，可通过“刷新AT”更新最新 FlowMusic Bearer；如只有现成 Bearer，可在导入 JSON 中使用 at/access_token 字段。': [
      'After entering a Supabase refresh token, click "Refresh AT" to obtain a fresh FlowMusic Bearer token. If you only have a Bearer token, import it via the JSON at/access_token field.',
      'Supabase refresh token 입력 후 "AT 갱신"으로 최신 FlowMusic Bearer 토큰을 발급받을 수 있습니다. 기존 Bearer만 있는 경우 JSON 가져오기에서 at/access_token 필드를 사용하세요.',
    ],
    '可直接粘贴 FlowMusic Bearer token；也可先填 refresh token 后点击刷新AT': [
      'Paste FlowMusic Bearer token directly, or enter refresh token and click Refresh AT',
      'FlowMusic Bearer 토큰을 직접 붙여넣거나, refresh token 입력 후 AT 갱신을 클릭하세요',
    ],
    '粘贴 FlowMusic Cookie（JSON 导出或浏览器 Cookie），自动解析填入相关字段': [
      'Paste FlowMusic Cookie (JSON export or browser Cookie string) to auto-parse credentials',
      'FlowMusic 쿠키(JSON 내보내기 또는 브라우저 쿠키)를 붙여넣으면 관련 필드가 자동으로 채워집니다',
    ],
    'Google provider_token，可直接换取最新 FlowMusic Bearer': [
      'Google provider_token — can directly exchange for a fresh FlowMusic Bearer',
      'Google provider_token — 최신 FlowMusic Bearer 토큰으로 직접 교환 가능',
    ],
    'provider_refresh_token，如 FlowMusic 返回则可留存': [
      'provider_refresh_token — optional backup if returned by FlowMusic',
      'provider_refresh_token — FlowMusic에서 반환된 경우 보관 가능',
    ],
    '如需留档可填写': ['Optional archive note', '보관용 (선택)'],
    'Token 代理': ['Token Proxy', '토큰 프록시'],
    '例如 http://user:pass@host:port': ['e.g. http://user:pass@host:port', '예: http://user:pass@host:port'],
    '添加备注信息': ['Add a note...', '메모를 입력하세요...'],
    'Token 刷新与代理': ['Token Refresh & Proxy', '토큰 갱신 및 프록시'],
    '启用 Bearer 自动刷新': ['Enable Bearer Auto-Refresh', 'Bearer 자동 갱신 활성화'],
    'Bearer 距离过期较近时自动使用 refresh token 更新': [
      'Automatically refresh Bearer using refresh token before expiry',
      'Bearer 만료가 임박하면 refresh token으로 자동 갱신합니다',
    ],
    '刷新间隔': ['Refresh Interval', '갱신 간격'],
    '分钟': ['min', '분'],
    '取消': ['Cancel', '취소'],
    '添加': ['Add', '추가'],
    '添加中...': ['Adding...', '추가 중...'],
    '保存': ['Save', '저장'],
    '保存中...': ['Saving...', '저장 중...'],
    '导入中...': ['Importing...', '가져오는 중...'],
    '选择 JSON 文件': ['Select JSON File', 'JSON 파일 선택'],
    '请选择文件': ['Choose a file', '파일을 선택하세요'],
    '支持 Token JSON、{tokens:[...]}，也支持浏览器导出的 FlowMusic Cookie JSON（自动解析 sb-sb-auth-token.0/1）。': [
      'Supports Token JSON array, {tokens:[...]}, or browser-exported FlowMusic Cookie JSON (auto-parses sb-sb-auth-token.0/1).',
      'Token JSON 배열, {tokens:[...]}, 브라우저에서 내보낸 FlowMusic 쿠키 JSON(sb-sb-auth-token.0/1 자동 파싱)을 모두 지원합니다.',
    ],
    '如果邮箱存在则会覆盖更新，不存在则会新增': [
      'Existing emails will be updated; new ones will be added.',
      '동일한 이메일이 있으면 덮어쓰고, 없으면 새로 추가합니다.',
    ],

    // ── Manage: Logs Panel ──────────────────────────────────────
    '实时任务': ['Live Tasks', '실시간 작업'],
    '完成日志': ['Completed Logs', '완료 로그'],
    '正在进行的任务': ['Running Tasks', '진행 중인 작업'],
    '自动刷新中': ['Auto-refreshing', '자동 새로고침 중'],
    '展示当前仍在运行的生成任务，含模型、阶段、进度和运行时长。': [
      'Shows currently running generation tasks with model, stage, progress, and elapsed time.',
      '현재 실행 중인 생성 작업의 모델, 단계, 진행률, 소요 시간을 실시간으로 표시합니다.',
    ],
    '仅展示当前内存中的运行中任务，任务结束后会自动移出。': [
      'Only displays active in-memory tasks; finished tasks are automatically removed.',
      '메모리에서 실행 중인 작업만 표시되며, 완료되면 자동으로 목록에서 제거됩니다.',
    ],
    '当前没有进行中的任务，新请求进来后会在这里实时显示。': [
      'No active tasks right now. Incoming requests will appear here in real time.',
      '현재 진행 중인 작업이 없습니다. 새 요청이 들어오면 여기에 실시간으로 표시됩니다.',
    ],
    '最近完成日志': ['Recent Completed Logs', '최근 완료 로그'],
    '最近 100 条': ['Last 100', '최근 100건'],
    '列表中保留最近完成或失败的请求，点开详情可查看完整请求和返回内容。': [
      'Keeps recent completed and failed requests. Click Details to inspect full request and response payloads.',
      '최근 완료되었거나 실패한 요청을 표시합니다. 상세를 눌러 전체 요청 및 응답 내용을 확인할 수 있습니다.',
    ],
    '主列表仅展示核心字段，详细结果放到“详情”里查看，避免横向滚动。': [
      'Only core fields are shown in the table; open Details for full outputs.',
      '메인 테이블에는 핵심 항목만 표시하며, 상세 결과는 "상세"에서 확인할 수 있습니다.',
    ],
    '当前页面会自动刷新运行中任务和最近完成日志，便于观察实时状态。': [
      'This page auto-refreshes live tasks and recent completed logs.',
      '이 페이지는 실행 중인 작업과 최근 완료 로그를 자동으로 새로고침합니다.',
    ],
    '清空日志': ['Clear Logs', '로그 비우기'],
    '暂无日志': ['No logs yet', '로그가 없습니다'],
    '日志详情': ['Log Details', '로그 상세'],
    '基本信息': ['Summary', '기본 정보'],
    '日志ID:': ['Log ID:', '로그 ID:'],
    '操作:': ['Operation:', '작업:'],
    '状态:': ['Status:', '상태:'],
    '状态码': ['Status', '상태 코드'],
    '状态码:': ['HTTP Status:', '상태 코드:'],
    '耗时:': ['Duration:', '소요 시간:'],
    '进度:': ['Progress:', '진행률:'],
    '时间': ['Time', '시각'],
    '时间:': ['Timestamp:', '시각:'],
    '进度': ['Progress', '진행률'],
    '耗时': ['Elapsed', '소요'],
    '开始': ['Started', '시작'],
    '结果摘要': ['Result Summary', '결과 요약'],
    '生成结果': ['Generated Output', '생성 결과'],
    '媒体资产信息': ['Media Assets', '미디어 자산 정보'],
    '无资产详情': ['No asset details', '자산 상세 없음'],
    '请求数据': ['Request Payload', '요청 데이터'],
    '响应数据': ['Response Payload', '응답 데이터'],
    '完整响应（大字段已截断）': ['Full Response (large fields truncated)', '전체 응답 (대용량 필드 생략됨)'],
    '错误原因': ['Error Reason', '오류 원인'],
    '错误响应': ['Error Response', '오류 응답'],
    '歌词（完整展开）': ['Lyrics (Full)', '가사 (전체 펼침)'],
    '上游返回的是纯音乐标记，不是折叠内容。': [
      'Upstream returned an instrumental marker (no vocals).',
      '업스트림이 인스트루멘털(보컬 없음) 마커를 반환했습니다.',
    ],
    '查看Base64预览': ['Preview Base64', 'Base64 미리보기'],
    'Base64长度:': ['Base64 length:', 'Base64 길이:'],
    '高清分辨率:': ['HD resolution:', '고해상도:'],
    '直接打开链接': ['Open URL directly', '링크 직접 열기'],
    '封面': ['Cover', '커버'],
    '视频': ['Video', '비디오'],
    '音频': ['Audio', '오디오'],
    '图片': ['Image', '이미지'],
    '音乐': ['Music', '음악'],
    '媒体': ['Media', '미디어'],
    '额外结果': ['Extra Outputs', '추가 결과'],
    '高清': ['HD', '고화질'],
    '主结果': ['Primary Output', '기본 결과'],
    '请求': ['Request', '요청'],
    '生成': ['Generate', '생성'],
    '排队中': ['Queued', '대기 중'],
    '处理中': ['Processing', '처리 중'],
    '已启动': ['Started', '시작됨'],
    '已完成': ['Completed', '완료됨'],
    '失败': ['Failed', '실패'],
    '已选中账号': ['Account selected', '계정 선택됨'],
    '账号已就绪': ['Account ready', '계정 준비됨'],
    '等待上游流式结果': ['Waiting for upstream stream', '업스트림 스트림 대기 중'],
    '轮询歌曲素材': ['Polling track assets', '트랙 에셋 폴링 중'],
    '缓存媒体中': ['Caching media', '미디어 캐싱 중'],
    '已返回结果': ['Result returned', '결과 반환됨'],
    '未知账号': ['Unknown account', '알 수 없는 계정'],
    '未知结果': ['Unknown result', '알 수 없는 결과'],
    '未知错误': ['Unknown error', '알 수 없는 오류'],
    'FlowMusic 音乐生成': ['FlowMusic Generation', 'FlowMusic 음악 생성'],

    // ── Manage: Settings Panel ──────────────────────────────────
    '安全配置': ['Security Settings', '보안 설정'],
    '管理员用户名': ['Admin Username', '관리자 사용자명'],
    '登录账号': ['Login username', '로그인 계정'],
    '旧密码': ['Current Password', '현재 비밀번호'],
    '输入旧密码': ['Enter current password', '현재 비밀번호 입력'],
    '新密码': ['New Password', '새 비밀번호'],
    '输入新密码': ['Enter new password', '새 비밀번호 입력'],
    '登录密码': ['Login password', '로그인 비밀번호'],
    '修改密码': ['Update Password', '비밀번호 변경'],
    'API 密钥配置': ['API Key Configuration', 'API 키 설정'],
    '当前 API Key': ['Current API Key', '현재 API 키'],
    '当前使用的 API Key（只读）': ['Currently active API Key (read-only)', '현재 사용 중인 API 키 (읽기 전용)'],
    '新 API Key': ['New API Key', '새 API 키'],
    '输入新的 API Key': ['Enter new API Key', '새 API 키 입력'],
    '用于客户端调用 API 的密钥': ['Secret key used by API clients', '클라이언트 API 호출용 비밀 키'],
    '更新 API Key': ['Update API Key', 'API 키 업데이트'],
    '代理配置': ['Proxy Configuration', '프록시 설정'],
    '启用请求代理': ['Enable Request Proxy', '요청 프록시 활성화'],
    '请求代理地址': ['Request Proxy URL', '요청 프록시 주소'],
    'http://127.0.0.1:7890 或 socks5://127.0.0.1:1080': [
      'http://127.0.0.1:7890 or socks5://127.0.0.1:1080',
      'http://127.0.0.1:7890 또는 socks5://127.0.0.1:1080',
    ],
    'http://127.0.0.1:7897 或 socks5://127.0.0.1:1080': [
      'http://127.0.0.1:7897 or socks5://127.0.0.1:1080',
      'http://127.0.0.1:7897 또는 socks5://127.0.0.1:1080',
    ],
    '支持 HTTP 和 SOCKS5 代理': ['Supports HTTP and SOCKS5 proxies', 'HTTP 및 SOCKS5 프록시 지원'],
    '媒体上传下载代理': ['Media Upload/Download Proxy', '미디어 업로드/다운로드 프록시'],
    '启用后，音频、封面和视频等媒体缓存下载可单独走该代理': [
      'Route audio, cover, and video media cache transfers through a separate proxy',
      '활성화하면 오디오·커버·비디오 미디어 캐시 전송에 별도 프록시를 사용합니다',
    ],
    '媒体上传下载代理地址': ['Media Proxy URL', '미디어 프록시 주소'],
    '测试代理': ['Test Proxy', '프록시 테스트'],
    '测试中...': ['Testing...', '테스트 중...'],
    '测试目标：': ['Test target:', '테스트 대상:'],
    '保存配置': ['Save Settings', '설정 저장'],
    '错误处理配置': ['Error Handling', '오류 처리 설정'],
    '错误封禁阈值': ['Error Ban Threshold', '오류 차단 임계값'],
    'Token 连续错误达到此次数后自动禁用': [
      'Automatically disable a token after this many consecutive errors',
      '토큰에서 연속 오류가 이 횟수에 도달하면 자동으로 비활성화합니다',
    ],
    'Token 轮询配置': ['Token Rotation', '토큰 로테이션 설정'],
    '轮询模式': ['Rotation Mode', '로테이션 모드'],
    '智能选择（低错误优先）': ['Smart (lowest error rate first)', '스마트 선택 (저오류 우선)'],
    '顺序轮询': ['Round-Robin (sequential)', '순차 로테이션'],
    '随机轮询使用默认负载优先策略；顺序轮询会按可用Token的稳定顺序依次使用，全部轮完后再开始下一轮。': [
      'Smart mode prioritizes healthy low-error accounts; round-robin cycles sequentially through active tokens.',
      '스마트 모드는 오류가 적은 정상 계정을 우선 선택하며, 순차 로테이션은 활성 토큰을 일정한 순서로 번갈아 사용합니다.',
    ],
    '缓存配置': ['Cache Configuration', '캐시 설정'],
    '启用缓存': ['Enable Cache', '캐시 활성화'],
    '关闭后，生成的音频、封面和视频将直接输出原始链接，不会缓存到本地': [
      'When disabled, generated audio, covers, and videos return upstream URLs directly without local caching',
      '비활성화하면 생성된 오디오·커버·비디오가 로컬에 캐시되지 않고 원본 링크로 직접 반환됩니다',
    ],
    '缓存存储方式': ['Cache Storage Backend', '캐시 저장소 방식'],
    '本地磁盘': ['Local Disk', '로컬 디스크'],
    'S3 对象存储': ['S3 Object Storage', 'S3 오브젝트 스토리지'],
    '本地模式走服务器 tmp 目录；S3/R2 均使用 S3 兼容协议。选择 R2 时无需填写公网访问前缀，返回对象存储直链。': [
      'Local mode stores files in server tmp dir; S3/R2 use the S3-compatible API. For R2, public URL prefix is omitted and direct object URLs are returned.',
      '로컬 모드는 서버 tmp 디렉터리를 사용하며 S3/R2는 S3 호환 프로토콜을 사용합니다. R2 선택 시 공개 URL 접두사 없이 직접 링크를 반환합니다.',
    ],
    '缓存超时时间（秒）': ['Cache TTL (seconds)', '캐시 만료 시간 (초)'],
    '文件缓存超时时间，范围：0-86400 秒，其中 0 表示永不过期，不自动删除缓存文件': [
      'File cache TTL (0–86400s). 0 means never expire automatically.',
      '파일 캐시 유지 시간(0~86400초). 0은 자동 삭제하지 않음(영구 보관)을 의미합니다.',
    ],
    '缓存文件访问域名': ['Public Cache Base URL', '캐시 파일 공개 도메인'],
    '留空则使用服务器地址，例如：https://yourdomain.com': [
      'Leave blank to use server origin, e.g. https://yourdomain.com',
      '비워 두면 서버 주소 사용 (예: https://yourdomain.com)',
    ],
    '🌐 当前生效的访问地址：': ['🌐 Effective public URL:', '🌐 현재 적용된 접속 주소:'],
    'S3 / 兼容对象存储参数': ['S3 / Compatible Storage Settings', 'S3 / 호환 오브젝트 스토리지 설정'],
    'Cloudflare R2 参数': ['Cloudflare R2 Settings', 'Cloudflare R2 설정'],
    'S3 或兼容对象存储参数，可按供应商要求填写 Endpoint、Region、Bucket 与访问密钥。': [
      'Configure S3-compatible Endpoint, Region, Bucket, and credentials per your provider.',
      '공급자 요구사항에 맞춰 Endpoint, Region, Bucket 및 액세스 키를 입력하세요.',
    ],
    'R2 使用 Cloudflare 的 S3 兼容 API Endpoint，Region 通常填 auto；公网访问前缀会被忽略并返回 R2 直链。': [
      'Use Cloudflare R2 S3-compatible Endpoint with Region set to auto; public prefix is ignored in favor of direct R2 URLs.',
      'R2는 Cloudflare S3 호환 Endpoint와 Region(보통 auto)을 사용하며, 공개 접두사는 무시되고 R2 직링크가 반환됩니다.',
    ],
    '这些字段仍按 S3 协议命名；R2 使用 Cloudflare 提供的 S3 API Endpoint、Access Key 和 Secret Key。': [
      'Fields follow S3 naming conventions; for R2, enter Cloudflare S3 API Endpoint, Access Key, and Secret Key.',
      '필드명은 S3 표준을 따릅니다. R2의 경우 Cloudflare S3 API Endpoint, Access Key, Secret Key를 입력하세요.',
    ],
    's3.amazonaws.com 或 minio.example.com': ['s3.amazonaws.com or minio.example.com', 's3.amazonaws.com 또는 minio.example.com'],
    '输入 S3 Secret Key': ['Enter S3 Secret Key', 'S3 Secret Key 입력'],
    '输入 R2 Secret Access Key': ['Enter R2 Secret Access Key', 'R2 Secret Access Key 입력'],
    'S3 公网访问前缀': ['S3 Public URL Prefix', 'S3 공개 URL 접두사'],
    '可选。填写后优先用于外部返回地址，适合 CDN 或对象存储自定义域名。': [
      'Optional. Preferred for external media URLs (ideal for CDN or custom domains).',
      '선택 사항. CDN 또는 커스텀 도메인 등 외부 반환 URL로 우선 사용됩니다.',
    ],
    '启用 HTTPS / SSL': ['Enable HTTPS / SSL', 'HTTPS / SSL 활성화'],
    '强制 Path Style': ['Force Path Style', 'Path Style 강제'],
    '测试缓存配置': ['Test Cache Config', '캐시 설정 테스트'],
    '生成配置': ['Generation Settings', '생성 설정'],
    '音乐生成超时时间（秒）': ['Music Generation Timeout (sec)', '음악 생성 타임아웃 (초)'],
    '音乐生成提交与流式等待超时时间，范围：60-3600 秒（1分钟-1小时）': [
      'Submission & streaming wait timeout: 60–3600 seconds (1 min – 1 hr)',
      '음악 생성 요청 및 스트리밍 대기 타임아웃: 60~3600초 (1분~1시간)',
    ],
    '素材轮询超时时间（秒）': ['Asset Polling Timeout (sec)', '에셋 폴링 타임아웃 (초)'],
    '歌曲音频、封面和视频素材轮询超时时间，范围：60-7200 秒（1分钟-2小时）': [
      'Polling timeout for audio, cover, and video assets: 60–7200 seconds (1 min – 2 hr)',
      '오디오·커버·비디오 에셋 폴링 타임아웃: 60~7200초 (1분~2시간)',
    ],
    '最大重试次数': ['Max Retries', '최대 재시도 횟수'],
    '生成、上传、轮询等请求失败时的最大重试次数，最小值为 1': [
      'Maximum retries for failed generate/upload/poll calls (min: 1)',
      '생성·업로드·폴링 실패 시 최대 재시도 횟수 (최소 1)',
    ],
    '调试配置': ['Debug Settings', '디버그 설정'],
    '启用调试模式': ['Enable Debug Mode', '디버그 모드 활성화'],
    '开启后，管理页日志接口会保留更详细的请求排查信息；仅建议临时排错时开启。': [
      'Retains verbose diagnostic details in admin logs. Recommended for temporary troubleshooting only.',
      '활성화하면 관리 페이지 로그 API에 상세한 디버깅 정보가 기록됩니다. 임시 트러블슈팅 시에만 권장합니다.',
    ],
    '调试模式会产生非常非常大量的日志，仅限Debug时候开启，否则磁盘boom': [
      'Debug mode generates very high log volume — enable only while debugging.',
      '디버그 모드는 매우 많은 로그를 생성합니다. 디버깅 시에만 일시적으로 사용하세요.',
    ],
    '注意：': ['Warning:', '주의:'],
    '说明：': ['Note:', '안내:'],
    '✅ 开关状态自动保存': ['✅ Toggle saves automatically', '✅ 스위치 상태 자동 저장'],
    '游客试用配置': ['Guest Trial Settings', '게스트 체험 설정'],
    '启用游客试用页': ['Enable Guest Trial Page', '게스트 체험 페이지 활성화'],
    '开启后访问 / 将展示无需 API Key 的试用页；关闭后 / 仍跳转到登录页。': [
      'When enabled, / serves the keyless guest studio; when disabled, / redirects to login.',
      '활성화하면 / 경로에서 API 키 없는 체험 페이지를 표시하며, 비활성화하면 로그인 페이지로 이동합니다.',
    ],
    '每 IP 每日限制次数': ['Daily Limit per IP', 'IP당 일일 제한 횟수'],
    '每个 IP 每天最多可生成次数，0 表示不限制': [
      'Max generations per IP per day (0 = unlimited)',
      'IP당 하루 최대 생성 횟수 (0 = 무제한)',
    ],
    '全局每日限制次数': ['Global Daily Limit', '전체 일일 제한 횟수'],
    '所有 IP 合计每天最多生成次数，0 表示不限制': [
      'Total generations across all IPs per day (0 = unlimited)',
      '모든 IP 합산 하루 최대 생성 횟수 (0 = 무제한)',
    ],
    '保存游客配置': ['Save Guest Settings', '게스트 설정 저장'],

    // ── Manage: Toasts, Dialogs & Errors ────────────────────────
    'Token添加成功': ['Token added', '토큰이 추가되었습니다'],
    'Token更新成功': ['Token updated', '토큰이 업데이트되었습니다'],
    'Token已启用': ['Token enabled', '토큰이 활성화되었습니다'],
    'Token已禁用': ['Token disabled', '토큰이 비활성화되었습니다'],
    'Token不存在': ['Token not found', '토큰을 찾을 수 없습니다'],
    'Token ID无效': ['Invalid Token ID', '유효하지 않은 토큰 ID입니다'],
    'Token详情加载失败': ['Failed to load token details', '토큰 상세 정보 로드 실패'],
    '状态更新成功': ['Status updated', '상태가 업데이트되었습니다'],
    '删除成功': ['Deleted', '삭제되었습니다'],
    '删除失败': ['Delete failed', '삭제 실패'],
    '操作失败': ['Operation failed', '작업 실패'],
    '保存失败': ['Save failed', '저장 실패'],
    '更新失败': ['Update failed', '업데이트 실패'],
    '请求失败': ['Request failed', '요청 실패'],
    'API请求失败': ['API request failed', 'API 요청 실패'],
    '配置保存成功': ['Settings saved', '설정이 저장되었습니다'],
    '代理配置保存成功': ['Proxy settings saved', '프록시 설정이 저장되었습니다'],
    '代理测试通过': ['Proxy test passed', '프록시 테스트 통과'],
    '代理测试未全部通过': ['Some proxy checks failed', '일부 프록시 테스트 실패'],
    '请求代理': ['Request Proxy', '요청 프록시'],
    '媒体代理': ['Media Proxy', '미디어 프록시'],
    '请先填写代理地址': ['Please enter a proxy URL first', '먼저 프록시 주소를 입력하세요'],
    '请先填写至少一个代理地址': ['Please enter at least one proxy URL', '프록시 주소를 하나 이상 입력하세요'],
    'Token轮询配置保存成功': ['Token rotation settings saved', '토큰 로테이션 설정이 저장되었습니다'],
    '缓存配置保存成功': ['Cache settings saved', '캐시 설정이 저장되었습니다'],
    '缓存配置加载成功': ['Cache settings loaded', '캐시 설정 로드 완료'],
    '生成配置保存成功': ['Generation settings saved', '생성 설정이 저장되었습니다'],
    '生成配置加载成功': ['Generation settings loaded', '생성 설정 로드 완료'],
    '游客配置已保存': ['Guest settings saved', '게스트 설정이 저장되었습니다'],
    '调试模式已开启': ['Debug mode enabled', '디버그 모드가 켜졌습니다'],
    '调试模式已关闭': ['Debug mode disabled', '디버그 모드가 꺼졌습니다'],
    'AT自动刷新已启用': ['AT auto-refresh enabled', 'AT 자동 갱신이 활성화되었습니다'],
    'AT自动刷新已禁用': ['AT auto-refresh disabled', 'AT 자동 갱신이 비활성화되었습니다'],
    '正在更新AT...': ['Refreshing AT...', 'AT 갱신 중...'],
    '正在刷新 Bearer...': ['Refreshing Bearer...', 'Bearer 갱신 중...'],
    '刷新成功！Bearer 已更新': ['Refreshed! Bearer updated', '갱신 성공! Bearer가 업데이트되었습니다'],
    '正在刷新余额...': ['Refreshing credits...', '잔액 새로고침 중...'],
    '正在同步 Google One 订阅权益...': ['Syncing Google One subscription...', 'Google One 구독 정보 동기화 중...'],
    '订阅权益同步成功': ['Subscription synced', '구독 정보가 동기화되었습니다'],
    '正在测试Token...': ['Testing token...', '토큰 테스트 중...'],
    '正在测试缓存配置...': ['Testing cache config...', '캐시 설정 테스트 중...'],
    '正在加载模型列表...': ['Loading models...', '모델 목록 불러오는 중...'],
    '未获取到可用模型。': ['No models available.', '사용 가능한 모델이 없습니다.'],
    '密码修改成功': ['Password updated', '비밀번호가 변경되었습니다'],
    '密码修改成功，请重新登录': ['Password updated. Please sign in again.', '비밀번호가 변경되었습니다. 다시 로그인하세요.'],
    'API Key 更新成功': ['API Key updated', 'API 키가 업데이트되었습니다'],
    'API Key 至少6个字符': ['API Key must be at least 6 characters', 'API 키는 최소 6자 이상이어야 합니다'],
    '新密码至少4个字符': ['New password must be at least 4 characters', '새 비밀번호는 최소 4자 이상이어야 합니다'],
    '请输入旧密码和新密码': ['Please enter current and new passwords', '현재 비밀번호와 새 비밀번호를 입력하세요'],
    '请输入新的 API Key': ['Please enter a new API Key', '새 API 키를 입력하세요'],
    '当前 API Key 为空': ['Current API Key is empty', '현재 API 키가 비어 있습니다'],
    '当前 API Key 为空，请先在系统配置中生成或更新 API Key': [
      'Current API Key is empty. Configure one in System Settings first.',
      '현재 API 키가 비어 있습니다. 시스템 설정에서 먼저 생성하거나 업데이트하세요.',
    ],
    '当前为免密管理模式 (PWLESS)': ['Passwordless Admin Mode (PWLESS)', '비밀번호 없는 관리 모드 (PWLESS)'],
    '没有Token可导出': ['No tokens to export', '내보낼 토큰이 없습니다'],
    '请选择JSON文件': ['Please choose a JSON file', 'JSON 파일을 선택하세요'],
    'JSON文件为空': ['JSON file is empty', 'JSON 파일이 비어 있습니다'],
    'JSON格式错误：应为数组或包含 tokens 数组的对象': [
      'Invalid JSON format: expected an array or an object with a tokens array',
      'JSON 형식 오류: 배열 또는 tokens 배열을 포함한 객체여야 합니다',
    ],
    '请先输入 Supabase refresh token': ['Please enter a Supabase refresh token first', '먼저 Supabase refresh token을 입력하세요'],
    'Bearer 直连模式请输入 FlowMusic Bearer': [
      'Please enter a FlowMusic Bearer token for Direct Bearer mode',
      'Bearer 직접 연결 모드에서는 FlowMusic Bearer 토큰을 입력하세요',
    ],
    'Cookie 协议刷新模式请输入 FlowMusic Cookie': [
      'Please enter a FlowMusic Cookie for Cookie Refresh mode',
      '쿠키 갱신 모드에서는 FlowMusic 쿠키를 입력하세요',
    ],
    '请输入 Supabase refresh token、Provider Token、Provider Refresh Token 或 FlowMusic Cookie': [
      'Please enter a Supabase refresh token, Provider Token, Provider Refresh Token, or FlowMusic Cookie',
      'Supabase refresh token, Provider Token, Provider Refresh Token 또는 FlowMusic 쿠키 중 하나를 입력하세요',
    ],
    '刷新间隔不能小于 5 分钟': ['Refresh interval cannot be less than 5 minutes', '갱신 간격은 5분 이상이어야 합니다'],
    '错误封禁阈值必须大于 0': ['Error ban threshold must be greater than 0', '오류 차단 임계값은 0보다 커야 합니다'],
    '限制次数不能为负数': ['Limit cannot be negative', '제한 횟수는 음수일 수 없습니다'],
    '最大重试次数不能小于 1': ['Max retries cannot be less than 1', '최대 재시도 횟수는 1 이상이어야 합니다'],
    '音乐生成超时时间必须在 60-3600 秒之间': [
      'Music generation timeout must be between 60 and 3600 seconds',
      '음악 생성 타임아웃은 60~3600초 사이여야 합니다',
    ],
    '素材轮询超时时间必须在 60-7200 秒之间': [
      'Asset polling timeout must be between 60 and 7200 seconds',
      '에셋 폴링 타임아웃은 60~7200초 사이여야 합니다',
    ],
    '缓存超时时间必须在 0-86400 秒之间，0 表示不删除': [
      'Cache TTL must be between 0 and 86400 seconds (0 = never delete)',
      '캐시 만료 시간은 0~86400초 사이여야 합니다 (0 = 삭제 안 함)',
    ],
    '缓存文件访问域名必须以 http:// 或 https:// 开头': [
      'Public cache domain must start with http:// or https://',
      '캐시 공개 도메인은 http:// 또는 https://로 시작해야 합니다',
    ],
    '日志不存在': ['Log entry not found', '로그를 찾을 수 없습니다'],
    '日志已清空': ['Logs cleared', '로그가 비워졌습니다'],
    '确定要删除这个Token吗?': ['Are you sure you want to delete this token?', '이 토큰을 삭제하시겠습니까?'],
    '确定要更新 API Key 吗？更新后需要通知所有客户端使用新密钥。': [
      'Update the API Key? All clients must be updated to use the new key.',
      'API 키를 변경하시겠습니까? 변경 후 모든 클라이언트에 새 키를 적용해야 합니다.',
    ],
    '确定要清空所有日志吗？此操作不可恢复！': [
      'Clear all logs? This action cannot be undone!',
      '모든 로그를 삭제하시겠습니까? 이 작업은 되돌릴 수 없습니다!',
    ],
    '确定要退出登录吗?': ['Sign out of the Admin Console?', '관리 콘솔에서 로그아웃하시겠습니까?'],
    '保存请求失败': ['Save request failed', '저장 요청 실패'],
    '保存缓存配置请求失败': ['Cache config save request failed', '캐시 설정 저장 요청 실패'],
    '请先选择模型': ['Please select a model first', '먼저 모델을 선택하세요'],
    '请输入提示词': ['Please enter a prompt', '프롬프트를 입력하세요'],
    '并发数必须大于 0': ['Concurrency must be greater than 0', '동시성 수는 0보다 커야 합니다'],
    '请求次数必须大于 0': ['Request count must be greater than 0', '요청 횟수는 0보다 커야 합니다'],
    '响应不支持流式读取': ['Response does not support streaming', '응답이 스트리밍을 지원하지 않습니다'],
    '单次生成测试中...': ['Running single test...', '단일 생성 테스트 중...'],
    '单次测试失败': ['Single test failed', '단일 테스트 실패'],
    '并发测试异常': ['Load test error', '동시 테스트 오류'],
    '准备就绪。': ['Ready.', '준비 완료.'],
    '等待测试。': ['Waiting for test.', '테스트 대기 중.'],
    '其他模型': ['Other Models', '기타 모델'],
    '/ 别名': ['/ Alias', '/ 별칭'],
    '可发起 OpenAI 兼容接口测试': ['Ready for OpenAI-compatible API testing', 'OpenAI 호환 API 테스트 가능'],
    '生成成功': ['Generation succeeded', '생성 성공'],
    '生成成功，已返回封面结果': ['Generation succeeded (cover returned)', '생성 성공 (커버 반환)'],
    '生成成功，已返回结果': ['Generation succeeded (result returned)', '생성 성공 (결과 반환)'],
    '生成成功，已返回结果地址': ['Generation succeeded (URL returned)', '생성 성공 (결과 URL 반환)'],
    '生成成功，已返回视频结果': ['Generation succeeded (video returned)', '생성 성공 (비디오 반환)'],
    '生成成功，已返回音频结果': ['Generation succeeded (audio returned)', '생성 성공 (오디오 반환)'],

    // ── Studio (test.html): Sidebar & Header ────────────────────
    '作曲生成': ['Compose', '작곡 생성'],
    '作曲生成工作台': ['Music Composition Studio', '작곡 생성 스튜디오'],
    '歌曲编辑台': ['Song Editor', '트랙 편집'],
    'Lyria 4 歌曲编辑台': ['Lyria 4 Song Editor', 'Lyria 4 트랙 편집기'],
    '上传与人声': ['Upload & Vocals', '업로드 & 보컬'],
    '音频上传与人声处理': ['Audio Upload & Vocal Tools', '오디오 업로드 및 보컬 처리'],
    '分轨与导出': ['Stems & Export', '스템 & 내보내기'],
    'Stem 分轨与多格式导出': ['Stem Separation & Multi-Format Export', '스템 분리 및 다중 포맷 내보내기'],
    '封面与 MV': ['Cover & MV', '커버 & MV'],
    '封面生图与 Veo 3.1 视频': ['Cover Art & Veo 3.1 Video', '커버 아트 및 Veo 3.1 비디오'],
    '实时流式 WS': ['Realtime WS', '실시간 스트림 WS'],
    'Lyria RealTime / Voice 实时流': ['Lyria RealTime / Voice Stream', 'Lyria RealTime / 보이스 실시간 스트림'],
    '资产与压测': ['Library & Load Test', '라이브러리 & 부하 테스트'],
    '账号曲库': ['Track Library', '트랙 라이브러리'],
    '账号曲库与作品管理': ['Account Library & Tracks', '계정 트랙 라이브러리 관리'],
    '并发压测台': ['Load Tester', '동시성 부하 테스트'],
    '并发压力测试台': ['Concurrent Load Tester', '동시성 부하 테스트'],
    '模型与安全': ['Models & Safety', '모델 & 안전 설정'],
    '上游模型同步与安全设置': ['Upstream Models & Safety Settings', '업스트림 모델 및 안전 설정'],
    '返回管理控制台': ['Back to Admin Console', '관리 콘솔로 돌아가기'],
    '打开游客体验页': ['Open Guest Studio', '게스트 페이지 열기'],
    'OpenAI / Studio 接口密钥': ['OpenAI / Studio API Key', 'OpenAI / 스튜디오 API 키'],
    '同步模型': ['Sync Models', '모델 동기화'],
    '独立窗口': ['Pop Out', '새 창'],
    '就绪': ['Ready', '준비됨'],
    '待机': ['Idle', '대기'],
    '线上': ['Cloud', '클라우드'],
    '模型': ['Models', '모델'],

    // ── Studio: KPI Strip ───────────────────────────────────────
    '当前模型': ['Active Model', '현재 모델'],
    '可用模型': ['Available Models', '사용 가능 모델'],
    '点击同步上游': ['Click to sync upstream', '클릭하여 업스트림 동기화'],
    '工作台作品': ['Studio Tracks', '스튜디오 트랙'],
    '会话 + 云端曲库': ['Session + Cloud Library', '세션 + 클라우드 라이브러리'],
    '最近耗时': ['Last Latency', '최근 소요 시간'],
    'SSE 实时流式进度推送': ['Real-time SSE progress stream', 'SSE 실시간 진행률 스트림'],

    // ── Studio: Compose Panel ───────────────────────────────────
    '编曲控制台': ['Composition Controls', '작곡 컨트롤'],
    'Lyria 4 支持 307s 完整编曲': ['Lyria 4 supports up to 307s full songs', 'Lyria 4 최대 307초 풀 트랙 지원'],
    '选择生成模型': ['Select Model', '생성 모델 선택'],
    '执行模式': ['Execution Mode', '실행 모드'],
    '直调 Tool-Call': ['Direct Tool-Call', '직접 Tool-Call'],
    '直调': ['Direct', '직접 호출'],
    '对话 Agent (Chat)': ['Chat Agent', '대화형 에이전트 (Chat)'],
    '对话 Agent': ['Chat Agent', '대화형 에이전트'],
    '方案': ['Protocol', '프로토콜'],
    '默认': ['Default', '기본'],
    '风格与编曲提示词': ['Style & Arrangement Prompt', '스타일 및 편곡 프롬프트'],
    '描述曲风、情绪、乐器、人声或氛围': [
      'Describe genre, mood, instruments, vocals, or vibe',
      '장르, 분위기, 악기, 보컬, 템포 등을 설명하세요',
    ],
    '90 年代东京城市流行（City Pop），温暖电钢琴、复古合成器与轻快放克贝斯，温柔女声，副歌抓耳': [
      '90s Tokyo City Pop with warm Rhodes electric piano, retro synths, groovy funk bass, smooth female vocals, catchy chorus',
      '90년대 도쿄 시티팝, 따뜻한 일렉트릭 피아노, 레트로 신디사이저, 경쾌한 펑크 베이스, 부드러운 여성 보컬, 중독성 있는 후렴',
    ],
    '自定义歌词': ['Custom Lyrics', '직접 가사 입력'],
    '支持 [Verse] / [Chorus] 结构标签，留空自动写词': [
      'Supports [Verse] / [Chorus] tags; leave blank for auto-lyrics',
      '[Verse] / [Chorus] 구조 태그 지원, 비워 두면 자동 작사',
    ],
    '[Verse 1]\n霓虹映在雨后的玻璃窗...\n\n[Chorus]\n今夜的旋律随风轻轻唱...': [
      '[Verse 1]\nNeon reflections on rain-kissed glass...\n\n[Chorus]\nTonight the melody drifts on the wind...',
      '[Verse 1]\n비 온 뒤 유리창에 비친 네온 불빛...\n\n[Chorus]\n오늘 밤 멜로디는 바람을 타고 흘러...',
    ],
    '可选': ['Optional', '선택'],
    '纯音乐（Instrumental，无人声）': ['Instrumental (no vocals)', '인스트루멘털 (보컬 없음)'],
    '自定义标题': ['Custom Title', '제목 지정'],
    '留空由模型自动拟题': ['Leave blank for auto-title', '비워 두면 자동 작명'],
    '时长 (秒)': ['Duration (sec)', '길이 (초)'],
    '如 120': ['e.g. 120', '예: 120'],
    '固定种子': ['Seed', '고정 시드'],
    '随机': ['Random', '랜덤'],
    '开始生成音乐': ['Generate Track', '음악 생성 시작'],
    '中止生成': ['Abort', '생성 중단'],
    '最新生成音轨': ['Latest Generated Tracks', '최근 생성된 트랙'],
    '0 首': ['0 tracks', '0곡'],
    '生成的音频、WAV、封面与歌词会在此实时呈现，支持一键发往编辑/分轨/MV。': [
      'Generated audio, WAV, cover art, and lyrics appear here with one-click actions to Edit, Stems, or MV.',
      '생성된 오디오, WAV, 커버, 가사가 실시간으로 표시되며 편집·스템·MV로 바로 보낼 수 있습니다.',
    ],
    '生成进度与遥测终端': ['Progress & Telemetry Console', '생성 진행률 및 텔레메트리 콘솔'],
    '等待提交生成任务...': ['Waiting for generation request...', '생성 요청 대기 중...'],

    // ── Studio: Edit Panel ──────────────────────────────────────
    '续写 Extend': ['Extend', '이어쓰기 (Extend)'],
    '局部重绘 Inpaint': ['Inpaint', '구간 재작성 (Inpaint)'],
    '翻唱 Cover': ['Cover', '커버 리믹스 (Cover)'],
    '源歌曲 Clip ID': ['Source Clip ID', '원본 트랙 Clip ID'],
    '可从曲库/上传页一键带入': ['Fill from Library or Upload tab', '라이브러리 또는 업로드에서 바로 가져오기'],
    '用当前播放': ['Use Playing', '현재 재생 트랙'],
    '目标风格描述 / 翻唱提示词': ['Target Style / Cover Prompt', '목표 스타일 / 커버 프롬프트'],
    '例如：转为爵士钢琴四重奏版本，加入萨克斯独奏': [
      'e.g. Transform into a jazz piano quartet with a warm saxophone solo',
      '예: 재즈 피아노 콰르텟 버전으로 편곡하고 색소폰 솔로 추가',
    ],
    '修改后歌词': ['Updated Lyrics', '수정할 가사'],
    '留空沿用原歌词或由 Lyria 4 续写': [
      'Leave blank to keep original lyrics or let Lyria 4 continue',
      '비워 두면 기존 가사 유지 또는 Lyria 4가 이어서 작사',
    ],
    '新标题': ['New Title', '새 제목'],
    '曲目总时长(s)': ['Track Duration (s)', '전체 길이 (초)'],
    '续写起点(s)': ['Extend Start (s)', '이어쓰기 시작 (초)'],
    '续写长度(s)': ['Extend Length (s)', '이어쓰기 길이 (초)'],
    '重绘起点(s)': ['Inpaint Start (s)', '재작성 시작 (초)'],
    '重绘终点(s)': ['Inpaint End (s)', '재작성 종료 (초)'],
    '提示词强度 (Prompt Strength)': ['Prompt Strength', '프롬프트 강도'],
    '选区: 118s → 148s': ['Range: 118s → 148s', '구간: 118s → 148s'],
    '提交歌曲编辑任务': ['Submit Song Edit', '트랙 편집 실행'],
    '编辑流式日志与输出': ['Edit Stream Log & Output', '편집 스트림 로그 및 결과'],
    '等待提交编辑任务（支持续写、局部替换、翻唱改风格）...': [
      'Waiting for edit task (Extend, Inpaint, or Cover)...',
      '편집 작업 대기 중 (이어쓰기, 구간 재작성, 커버 리믹스 지원)...',
    ],

    // ── Studio: Upload & Vocals Panel ───────────────────────────
    '音频上传与版权/人声检测': ['Audio Upload & Copyright/Vocal Check', '오디오 업로드 및 저작권/보컬 검사'],
    '点击或拖拽音频文件到此处': ['Click or drop an audio file here', '여기를 클릭하거나 오디오 파일을 끌어다 놓으세요'],
    '支持 MP3 / WAV / M4A / FLAC，自动执行上传 + 版权 CID 与人声合规审核 + 确认入库': [
      'Supports MP3 / WAV / M4A / FLAC — runs upload, copyright CID & vocal compliance check, and confirms into library',
      'MP3 / WAV / M4A / FLAC 지원 — 업로드, 저작권 CID·보컬 준수 검사 및 라이브러리 등록을 자동 수행합니다',
    ],
    '未选择文件': ['No file selected', '선택된 파일 없음'],
    '上传并审核确认': ['Upload & Verify', '업로드 및 검증 확인'],
    '人声处理 & Vocal-to-Track 工具': ['Vocal Processing & Vocal-to-Track', '보컬 처리 & 보컬-투-트랙 도구'],
    '目标 Clip ID': ['Target Clip ID', '대상 Clip ID'],
    '上传后自动填入，或手动粘贴 clip_id': [
      'Auto-filled after upload, or paste a clip_id',
      '업로드 후 자동 입력되거나 clip_id를 직접 붙여넣으세요',
    ],
    '一键去除人声 (Remove Vocals)': ['Remove Vocals (Instrumental)', '원클릭 보컬 제거'],
    '音频转写歌词 (Transcription)': ['Transcribe Lyrics', '오디오 가사 받아쓰기'],
    '送入编辑台编曲 (Vocal-to-Track)': ['Send to Editor (Vocal-to-Track)', '편집기로 보내기 (Vocal-to-Track)'],
    '上传体积': ['File Size', '파일 크기'],
    '上传时长': ['Duration', '길이'],
    '未上传': ['Not uploaded', '미업로드'],
    '已入库': ['Saved', '등록 완료'],
    '上传音频并完成审核后，可在此去除人声、转写歌词或直接用于 Lyria 4 翻唱/编曲。': [
      'After uploading and verifying audio, remove vocals, transcribe lyrics, or send straight to Lyria 4 for cover/arrangement.',
      '오디오 업로드 및 검증 후 보컬 제거, 가사 전사, 또는 Lyria 4 커버·편곡으로 바로 활용할 수 있습니다.',
    ],

    // ── Studio: Stems & Export Panel ────────────────────────────
    'Stem 多轨分离与混音台': ['Stem Separation & Mixer', '스템 다중 트랙 분리 및 믹서'],
    '输入 clip_id 提取人声/鼓/贝斯/伴奏分轨': [
      'Enter clip_id to separate vocals, drums, bass, and backing stems',
      'clip_id를 입력해 보컬·드럼·베이스·반주 스템을 분리하세요',
    ],
    '提取分轨': ['Extract Stems', '스템 추출'],
    '同步播放全部轨': ['Play All Stems', '전체 트랙 동시 재생'],
    '全部暂停': ['Pause All', '전체 일시 정지'],
    '归零重播': ['Restart All', '처음부터 재생'],
    '点击「提取分轨」后将并行解码并缓存各音轨，可实时独立开关与调节音量。': [
      'Click "Extract Stems" to decode and cache stems in parallel with independent mute, solo, and volume controls.',
      '"스템 추출"을 클릭하면 각 트랙을 병렬 디코딩·캐싱하며 개별 음소거/솔로/볼륨 조절이 가능합니다.',
    ],
    '多格式原生导出 & 歌词时间戳': ['Multi-Format Export & Lyric Timestamps', '다중 포맷 내보내기 & 가사 타임스탬프'],
    '输入或粘贴 clip_id': ['Enter or paste clip_id', 'clip_id 입력 또는 붙여넣기'],
    '导出 MP3': ['Export MP3', 'MP3 내보내기'],
    '导出无损 WAV': ['Export Lossless WAV', '무손실 WAV 내보내기'],
    '导出 M4A': ['Export M4A', 'M4A 내보내기'],
    '获取歌词时间戳': ['Get Lyric Timestamps', '가사 타임스탬프 가져오기'],
    '选择 Clip ID 后可直接流式下载 MP3 / WAV / M4A，或调用 songs__get_lyrics_timestamps 获取逐句歌词时间轴。': [
      'Stream-download MP3 / WAV / M4A or fetch synced line-by-line lyric timestamps for any Clip ID.',
      'Clip ID를 선택해 MP3 / WAV / M4A를 바로 다운로드하거나 문장별 가사 타임스탬프를 조회할 수 있습니다.',
    ],
    '静音': ['Mute', '음소거'],
    '取消静音': ['Unmute', '음소거 해제'],
    '独奏': ['Solo', '솔로'],
    '下载': ['Download', '다운로드'],

    // ── Studio: Cover & MV Panel ────────────────────────────────
    '封面生图 (Cover Studio)': ['Cover Art Studio', '커버 아트 스튜디오'],
    '封面画面提示词': ['Cover Art Prompt', '커버 이미지 프롬프트'],
    '雨夜霓虹下的复古合成器与黑胶唱片，赛博朋克胶片质感，高对比光影': [
      'Retro synthesizer and vinyl record under neon rain at night, cyberpunk film grain, high-contrast lighting',
      '비 오는 밤 네온 아래 레트로 신디사이저와 바이닐 레코드, 사이버펑크 필름 질감, 고대비 조명',
    ],
    '生成专辑封面': ['Generate Album Cover', '앨범 커버 생성'],
    '封面生成成功': ['Cover generated', '커버 생성 완료'],
    '打开原图': ['Open Full Image', '원본 이미지 열기'],
    'AI 视频与 MV (Veo 3.1 Fast)': ['AI Video & MV (Veo 3.1 Fast)', 'AI 비디오 및 MV (Veo 3.1 Fast)'],
    '查询视频配额': ['Check Video Quota', '비디오 쿼터 조회'],
    '图生视频 (Veo 3.1)': ['Image-to-Video (Veo 3.1)', '이미지→비디오 (Veo 3.1)'],
    '封面 Image ID': ['Cover Image ID', '커버 Image ID'],
    '可选，点击左侧生成自动填入': ['Optional — auto-filled after generating cover', '선택 — 왼쪽에서 커버 생성 시 자동 입력'],
    '视频动态提示词': ['Video Motion Prompt', '비디오 모션 프롬프트'],
    '镜头缓缓推近发光的复古合成器键盘，雨滴滑落窗面，电影感慢动作': [
      'Slow cinematic push-in on a glowing vintage synth keyboard as raindrops slide down the window',
      '빛나는 레트로 신디사이저 건반으로 천천히 다가가는 시네마틱 슬로모션, 창문을 타고 흐르는 빗방울',
    ],
    '生成 Veo 视频并轮询': ['Generate Veo Video', 'Veo 비디오 생성 및 폴링'],
    '歌曲 MV 导出': ['Music Video (MV) Export', '뮤직비디오 (MV) 내보내기'],
    '歌曲 Clip ID': ['Song Clip ID', '트랙 Clip ID'],
    '输入 clip_id': ['Enter clip_id', 'clip_id 입력'],
    '可选 image_id': ['Optional image_id', '선택 image_id'],
    '可选，可从「封面与 MV」生成': ['Optional — generate from Cover Studio', '선택 — 커버 스튜디오에서 생성 가능'],
    '渲染歌曲 MV': ['Render Song MV', '트랙 MV 렌더링'],
    '等待视频或配额查询任务...': ['Waiting for video or quota task...', '비디오 또는 쿼터 조회 대기 중...'],

    // ── Studio: Realtime WS Panel ───────────────────────────────
    '实时 WebSocket 控制面板': ['Realtime WebSocket Controls', '실시간 WebSocket 제어 패널'],
    '实时 WS 通道': ['Realtime WS Channel', '실시간 WS 채널'],
    '未连接': ['Disconnected', '연결 안 됨'],
    '已连接': ['Connected', '연결됨'],
    '连接上游 WS': ['Connect Upstream WS', '업스트림 WS 연결'],
    '断开连接': ['Disconnect', '연결 끊기'],
    '实时提示词 1': ['Live Prompt 1', '실시간 프롬프트 1'],
    '权重 1.0': ['Weight 1.0', '가중치 1.0'],
    '实时提示词 2': ['Live Prompt 2', '실시간 프롬프트 2'],
    '权重 0.5': ['Weight 0.5', '가중치 0.5'],
    '如 108': ['e.g. 108', '예: 108'],
    '密度 Density (0-1)': ['Density (0–1)', '밀도 Density (0-1)'],
    '明亮度 Brightness': ['Brightness', '밝기 Brightness'],
    '下发 setPrompts': ['Send setPrompts', 'setPrompts 전송'],
    '下发 setConfig': ['Send setConfig', 'setConfig 전송'],
    '可选会话 Conversation ID': ['Optional Conversation ID', '선택 Conversation ID'],
    '留空自动创建语音会话': ['Leave blank to auto-create voice session', '비워 두면 음성 세션 자동 생성'],
    '开启 16kHz 麦克风对话': ['Start 16kHz Mic Stream', '16kHz 마이크 스트림 시작'],
    '停止麦克风': ['Stop Mic', '마이크 중지'],
    '打断播报 (Interrupt)': ['Interrupt', '발화 중단 (Interrupt)'],
    '实时帧监视器': ['Live Frame Monitor', '실시간 프레임 모니터'],
    '点击「连接上游 WS」将通过服务端租用账号并自动完成 Supabase JWT 鉴权握手。': [
      'Click "Connect Upstream WS" to lease an account and complete the Supabase JWT handshake automatically.',
      '"업스트림 WS 연결"을 누르면 서버가 계정을 임대하고 Supabase JWT 인증 핸드셰이크를 자동 완료합니다.',
    ],

    // ── Studio: Library Panel ───────────────────────────────────
    '账号云端曲库 & 本次生成记录': ['Cloud Track Library & Session History', '클라우드 트랙 라이브러리 & 생성 기록'],
    '搜索标题 / Clip ID...': ['Search title / Clip ID...', '제목 / Clip ID 검색...'],
    '拉取云端曲库': ['Fetch Cloud Library', '클라우드 라이브러리 불러오기'],
    '点击「拉取云端曲库」或先生成一首歌曲。': [
      'Click "Fetch Cloud Library" or generate a track first.',
      '"클라우드 라이브러리 불러오기"를 클릭하거나 먼저 트랙을 생성하세요.',
    ],
    '暂无音轨': ['No tracks yet', '트랙이 없습니다'],
    '试听': ['Play', '재생'],
    '续写/编辑': ['Extend / Edit', '이어쓰기/편집'],
    '制作 MV': ['Make MV', 'MV 제작'],

    // ── Studio: Bench Panel ─────────────────────────────────────
    '并发压力测试配置': ['Concurrent Load Test Setup', '동시성 부하 테스트 설정'],
    '测试模型': ['Test Model', '테스트 모델'],
    '并发数': ['Concurrency', '동시 요청 수'],
    '总请求数': ['Total Requests', '총 요청 수'],
    '压测提示词': ['Benchmark Prompt', '테스트 프롬프트'],
    '一首轻快的复古合成波器乐，110 bpm': [
      'An upbeat retro synthwave instrumental at 110 BPM',
      '경쾌한 레트로 신스웨이브 인스트루멘털, 110 BPM',
    ],
    '开始并发压测': ['Start Load Test', '부하 테스트 시작'],
    '停止': ['Stop', '중지'],
    '压测实时指标': ['Live Benchmark Metrics', '실시간 테스트 지표'],
    '成功 / 失败': ['Succeeded / Failed', '성공 / 실패'],
    '平均耗时 / 总耗时': ['Avg / Total Latency', '평균 / 총 소요 시간'],
    '压测运行中': ['Running load test', '부하 테스트 실행 중'],
    '已中止': ['Aborted', '중단됨'],

    // ── Studio: Safety & Upstream Models Panel ──────────────────
    '上游动态模型清单 (/__api/models)': ['Upstream Dynamic Models (/__api/models)', '업스트림 동적 모델 목록 (/__api/models)'],
    '强制刷新': ['Force Refresh', '강제 새로고침'],
    '点击「强制刷新」查询实时上游模型': [
      'Click "Force Refresh" to query live upstream models',
      '"강제 새로고침"을 눌러 실시간 업스트림 모델을 조회하세요',
    ],
    '无数据': ['No data', '데이터 없음'],
    '上游账号安全与水印设置': ['Upstream Account Safety & Watermark', '업스트림 계정 안전 및 워터마크 설정'],
    '读取设置': ['Load Settings', '설정 불러오기'],
    '启用 SynthID 音频水印 (enable_watermark)': ['Enable SynthID Audio Watermark (enable_watermark)', 'SynthID 오디오 워터마크 활성화 (enable_watermark)'],
    '启用内容安全模式 (safe_mode)': ['Enable Content Safety Mode (safe_mode)', '콘텐츠 안전 모드 활성화 (safe_mode)'],
    '保存上游设置': ['Save Upstream Settings', '업스트림 설정 저장'],
    '点击「读取设置」从 FlowMusic 获取当前账号的水印与安全模式开关。': [
      'Click "Load Settings" to read current watermark and safety mode toggles from FlowMusic.',
      '"설정 불러오기"를 클릭하여 현재 계정의 워터마크 및 안전 모드 설정을 확인하세요.',
    ],

    // ── Studio: Bottom Deck & Drawer ────────────────────────────
    '未加载音轨': ['No track loaded', '로드된 트랙 없음'],
    '选择或生成任意歌曲试听': ['Select or generate a track to play', '재생할 트랙을 선택하거나 생성하세요'],
    '音量': ['Volume', '볼륨'],
    '编辑': ['Edit', '편집'],
    '分轨': ['Stems', '스템'],
    '音轨详情': ['Track Details', '트랙 상세'],
    '关闭': ['Close', '닫기'],
    '租约': ['Lease', '리스'],
    '缓存': ['Cache', '캐시'],
    '编辑指令': ['Edit Instruction', '편집 지시'],
    '如：副歌鼓点更紧凑': ['e.g. Make the chorus drums punchier', '예: 후렴구 드럼을 더 타이트하게'],

    // ── Studio: Runtime Toasts & Logs ───────────────────────────
    '请先在右上角填写 API Key': ['Please enter an API Key in the top-right first', '먼저 우측 상단에 API 키를 입력하세요'],
    '请先填写 API Key': ['Please enter an API Key first', '먼저 API 키를 입력하세요'],
    '请先填写 Clip ID': ['Please enter a Clip ID first', '먼저 Clip ID를 입력하세요'],
    '请先输入 Clip ID': ['Please enter a Clip ID first', '먼저 Clip ID를 입력하세요'],
    '请填写源歌曲 Clip ID': ['Please enter the source song Clip ID', '원본 트랙 Clip ID를 입력하세요'],
    '请输入提示词或歌词': ['Please enter a prompt or lyrics', '프롬프트 또는 가사를 입력하세요'],
    '缺少 Clip ID': ['Missing Clip ID', 'Clip ID가 없습니다'],
    '当前没有可用曲目，请先生成或拉取曲库': [
      'No tracks available yet — generate a song or fetch your library first',
      '사용 가능한 트랙이 없습니다. 먼저 곡을 생성하거나 라이브러리를 불러오세요',
    ],
    '请先选择一首曲目': ['Please select a track first', '먼저 트랙을 선택하세요'],
    '请先连接 WS': ['Please connect WebSocket first', '먼저 WebSocket에 연결하세요'],
    '请先连接 Voice WS': ['Please connect Voice WebSocket first', '먼저 Voice WebSocket에 연결하세요'],
    '生成中...': ['Generating...', '생성 중...'],
    '编辑中...': ['Editing...', '편집 중...'],
    '编辑生成中': ['Editing track', '트랙 편집 중'],
    '编辑完成': ['Edit complete', '편집 완료'],
    '编辑失败': ['Edit failed', '편집 실패'],
    '歌曲编辑完成': ['Song edit complete', '트랙 편집 완료'],
    '完成': ['Done', '완료'],
    '已发送中止信号，服务端将同步叫停上游会话以节省积分': [
      'Abort signal sent — server will cancel the upstream session to save credits',
      '중단 신호 전송 완료 — 크레딧 절약을 위해 서버가 업스트림 세션을 중단합니다',
    ],
    '正在上传音频并等待版权 CID / 人声安全审核...': [
      'Uploading audio and waiting for copyright CID / vocal safety review...',
      '오디오 업로드 및 저작권 CID / 보컬 안전 심사 대기 중...',
    ],
    '音频上传审核通过': ['Audio upload verified', '오디오 업로드 심사 통과'],
    '人声消除请求完成': ['Vocal removal complete', '보컬 제거 완료'],
    '未返回分轨数据': ['No stem data returned', '반환된 스템 데이터가 없습니다'],
    '封面已生成并自动填入 Image ID': ['Cover art generated & Image ID filled', '커버 생성 완료 및 Image ID 자동 입력됨'],
    '16kHz 麦克风采集已启动': ['16kHz microphone capture started', '16kHz 마이크 녹음 시작됨'],
    'WebSocket 已建立，等待上游 authenticated 帧...': [
      'WebSocket opened, waiting for upstream authenticated frame...',
      'WebSocket 연결됨, 업스트림 authenticated 프레임 대기 중...',
    ],
    'WebSocket 传输错误': ['WebSocket transport error', 'WebSocket 전송 오류'],
    '上游安全与水印设置已更新': ['Upstream safety & watermark settings updated', '업스트림 안전 및 워터마크 설정이 업데이트되었습니다'],
  };

  // Prefix rules: "Chinese prefix" -> ["English prefix", "한국어 접두사"]
  const PREFIXES = [
    ['登录失败 (HTTP', ['Sign-in failed (HTTP', '로그인 실패 (HTTP']],
    ['连接失败：', ['Connection failed: ', '연결 실패: ']],
    ['保存失败:', ['Save failed:', '저장 실패:']],
    ['删除失败:', ['Delete failed:', '삭제 실패:']],
    ['添加失败:', ['Add failed:', '추가 실패:']],
    ['更新失败:', ['Update failed:', '업데이트 실패:']],
    ['修改失败:', ['Change failed:', '변경 실패:']],
    ['操作失败:', ['Operation failed:', '작업 실패:']],
    ['导入失败:', ['Import failed:', '가져오기 실패:']],
    ['导出失败:', ['Export failed:', '내보내기 실패:']],
    ['清空失败:', ['Clear failed:', '비우기 실패:']],
    ['刷新失败:', ['Refresh failed:', '새로고침 실패:']],
    ['刷新余额失败:', ['Failed to refresh credits:', '잔액 새로고침 실패:']],
    ['同步订阅失败:', ['Failed to sync plan:', '구독 동기화 실패:']],
    ['测试失败:', ['Test failed:', '테스트 실패:']],
    ['代理测试失败:', ['Proxy test failed:', '프록시 테스트 실패:']],
    ['缓存配置测试失败:', ['Cache config test failed:', '캐시 설정 테스트 실패:']],
    ['文件解析失败:', ['Failed to parse file:', '파일 파싱 실패:']],
    ['加载配置失败:', ['Failed to load settings:', '설정 로드 실패:']],
    ['加载Token失败:', ['Failed to load tokens:', '토큰 로드 실패:']],
    ['加载统计失败:', ['Failed to load stats:', '통계 로드 실패:']],
    ['加载日志失败:', ['Failed to load logs:', '로그 로드 실패:']],
    ['加载进行中任务失败:', ['Failed to load live tasks:', '실행 중 작업 로드 실패:']],
    ['加载代理配置失败:', ['Failed to load proxy settings:', '프록시 설정 로드 실패:']],
    ['加载缓存配置失败:', ['Failed to load cache settings:', '캐시 설정 로드 실패:']],
    ['加载生成配置失败:', ['Failed to load generation settings:', '생성 설정 로드 실패:']],
    ['加载轮询模式配置失败:', ['Failed to load rotation settings:', '로테이션 설정 로드 실패:']],
    ['加载AT自动刷新配置失败:', ['Failed to load AT auto-refresh settings:', 'AT 자동 갱신 설정 로드 실패:']],
    ['保存轮询模式配置失败:', ['Failed to save rotation settings:', '로테이션 설정 저장 실패:']],
    ['Token详情加载失败:', ['Failed to load token details:', '토큰 상세 로드 실패:']],
    ['Token无效:', ['Invalid token:', '유효하지 않은 토큰:']],
    ['加载模型失败:', ['Failed to load models:', '모델 로드 실패:']],
    ['拉取曲库失败:', ['Failed to fetch library:', '라이브러리 로드 실패:']],
    ['生成失败:', ['Generation failed:', '생성 실패:']],
    ['上传失败:', ['Upload failed:', '업로드 실패:']],
    ['分轨失败:', ['Stem separation failed:', '스템 분리 실패:']],
    ['视频失败:', ['Video failed:', '비디오 실패:']],
    ['MV 失败:', ['MV failed:', 'MV 실패:']],
    ['配额查询失败:', ['Quota lookup failed:', '쿼터 조회 실패:']],
    ['读取失败:', ['Read failed:', '불러오기 실패:']],
    ['失败:', ['Failed:', '실패:']],
    ['无法打开麦克风:', ['Cannot open microphone:', '마이크를 열 수 없습니다:']],
    ['单次测试失败:', ['Single test failed:', '단일 테스트 실패:']],
    ['并发测试异常:', ['Load test error:', '동시 테스트 오류:']],
    ['请求失败:', ['Request failed:', '요청 실패:']],
    ['已带入:', ['Loaded:', '불러옴:']],
    ['已选择:', ['Selected:', '선택됨:']],
    ['已读取设置:', ['Loaded settings:', '설정 불러옴:']],
    ['设置已保存:', ['Settings saved:', '설정 저장됨:']],
    ['视频配额:', ['Video quota:', '비디오 쿼터:']],
    ['转写结果:', ['Transcription:', '전사 결과:']],
    ['人声消除返回:', ['Vocal removal result:', '보컬 제거 결과:']],
    ['时长:', ['Duration:', '길이:']],
    ['任务:', ['Task:', '작업:']],
    ['已断开 (', ['Disconnected (', '연결 끊김 (']],
    ['模型列表加载失败，已使用内置候选模型:', ['Model list failed, using built-in defaults:', '모델 목록 로드 실패, 내장 기본 모델 사용:']],
    ['模型接口加载失败，已使用内置候选模型:', ['Model endpoint failed, using built-in defaults:', '모델 API 로드 실패, 내장 기본 모델 사용:']],
  ];

  // Regex rules: [RegExp, enReplacer, koReplacer]
  const PATTERNS = [
    [/^(\d+(?:\.\d+)?)秒$/, '$1s', '$1초'],
    [/^(\d+)分钟$/, '$1 min', '$1분'],
    [/^(\d+)小时$/, '$1 hr', '$1시간'],
    [/^(\d+)天$/, '$1d', '$1일'],
    [/^(\d+)\s*个模型$/, '$1 models', '모델 $1개'],
    [/^线上\s*(\d+)\s*模型$/, 'Online: $1 model(s)', '온라인 모델 $1개'],
    [/^(\d+)\s*首$/, '$1 tracks', '$1곡'],
    [/^已同步\s*(\d+)\s*个模型$/, 'Synced $1 models', '모델 $1개 동기화됨'],
    [/^已提取\s*(\d+)\s*个分轨$/, 'Extracted $1 stems', '스템 $1개 추출됨'],
    [/^已导出\s*(\d+)\s*个Token$/, 'Exported $1 tokens', '토큰 $1개 내보냄'],
    [/^歌曲与封面（(\d+)首）$/, 'Tracks & Covers ($1)', '트랙 및 커버 ($1곡)'],
    [/^并发上限\s*(\d+)$/, 'Concurrency limit $1', '동시성 상한 $1'],
    [/^导入成功！新增:\s*(\d+),\s*更新:\s*(\d+)$/, 'Import succeeded! Added: $1, Updated: $2', '가져오기 성공! 추가: $1, 업데이트: $2'],
    [/^Token有效！用户:\s*(.+?)，余额:\s*(.+)$/, 'Token valid! User: $1, Credits: $2', '토큰 유효! 사용자: $1, 잔액: $2'],
    [/^AT更新成功!\s*新过期时间:\s*(.+)$/, 'AT refreshed! New expiry: $1', 'AT 갱신 성공! 새 만료 시각: $1'],
    [/^套餐到期:\s*(.+)$/, 'Plan expires: $1', '구독 만료: $1'],
    [/^余额刷新成功:\s*(.+)$/, 'Credits refreshed: $1', '잔액 새로고침 완료: $1'],
    [/^选区:\s*(.+?)\s*→\s*(.+)$/, 'Range: $1 → $2', '구간: $1 → $2'],
    [/^压测结束：成功\s*(\d+)\s*\/\s*失败\s*(\d+)$/, 'Load test finished: $1 ok / $2 failed', '부하 테스트 종료: 성공 $1 / 실패 $2'],
    [/^并发测试中:\s*(\d+)\/(\d+)，成功\s*(\d+)，失败\s*(\d+)$/, 'Load testing: $1/$2 ($3 ok, $4 failed)', '동시 테스트 중: $1/$2 (성공 $3, 실패 $4)'],
    [/^并发测试中:\s*(\d+)\/(\d+)$/, 'Load testing: $1/$2', '동시 테스트 중: $1/$2'],
    [/^并发测试完成:\s*成功\s*(\d+)，失败\s*(\d+)，总耗时\s*(.+)$/, 'Load test done: $1 ok, $2 failed, total $3', '동시 테스트 완료: 성공 $1, 실패 $2, 총 $3'],
    [/^单次测试完成，耗时\s*(.+)$/, 'Single test finished in $1', '단일 테스트 완료 (소요: $1)'],
    [/^平均\s*(.+?)，最快\s*(.+?)，最慢\s*(.+)$/, 'Avg $1, Min $2, Max $3', '평균 $1, 최소 $2, 최대 $3'],
    [/^完成！耗时\s*(.+?)，产出\s*(\d+)\s*首音轨$/, 'Done in $1 — generated $2 track(s)', '완료! 소요 $1, 트랙 $2곡 생성'],
    [/^生成完成，共\s*(\d+)\s*首音轨$/, 'Generation complete ($1 track(s))', '생성 완료 (총 $1곡)'],
    [/^编辑完成，返回\s*(\d+)\s*首新版本$/, 'Edit complete — $1 new version(s)', '편집 완료 — 새 버전 $1곡 반환'],
    [/^成功分离\s*(\d+)\s*个分轨:\s*(.+)$/, 'Separated $1 stems: $2', '스템 $1개 분리 완료: $2'],
    [/^开始流式导出\s*(.+?)\s*→\s*(.+)$/, 'Streaming export $1 → $2', '$1 스트리밍 내보내기 시작 → $2'],
    [/^上传确认成功！clip_id=(.+?)\s*\|\s*has_vocals=(.+?)\s*\|\s*has_cid_match=(.+)$/, 'Upload confirmed! clip_id=$1 | has_vocals=$2 | has_cid_match=$3', '업로드 확인 완료! clip_id=$1 | has_vocals=$2 | has_cid_match=$3'],
    [/^正在连接\s*(.+?)\s*\.\.\.$/, 'Connecting to $1 ...', '$1 연결 중...'],
    [/^连接关闭\s*code=(.+)$/, 'Connection closed (code=$1)', '연결 종료 (code=$1)'],
    [/^MV 渲染状态:\s*(.+)$/, 'MV render status: $1', 'MV 렌더링 상태: $1'],
    [/^视频状态:\s*(.+)$/, 'Video status: $1', '비디오 상태: $1'],
    [/^已拉取云端\s*(\d+)\s*首作品$/, 'Fetched $1 cloud track(s)', '클라우드 트랙 $1곡 불러옴'],
    [/^AI 音乐作品 #(\d+)$/, 'AI Music Track #$1', 'AI 음악 트랙 #$1'],
    [/^一首(.+?)风格的歌曲，编曲层次丰富，副歌旋律抓耳$/, 'A $1 song with rich arrangement and a catchy chorus', '풍부한 편곡과 중독성 있는 후렴의 $1 스타일 곡'],
    [/^请选择\s*(.+?)\s*模式时必须填写\s*(.+)$/, '$2 is required for $1 mode', '$1 모드 선택 시 $2 입력이 필요합니다'],
    [/^(.+?)\s*公网访问前缀必须以 http:\/\/ 或 https:\/\/ 开头$/, '$1 public URL prefix must start with http:// or https://', '$1 공개 URL 접두사는 http:// 또는 https://로 시작해야 합니다'],
    [/^当前仅展示最近更新的 100 个任务，其余\s*(\d+)\s*个任务仍在运行，可通过顶部数量查看总量。$/, 'Showing the 100 most recently updated tasks; $1 more running (see total above).', '최근 업데이트된 100개 작업만 표시됩니다. 나머지 $1개 작업이 실행 중이며 상단에서 전체 수량을 확인할 수 있습니다.'],
    [/^(.+?)预览加载失败$/, '$1 preview failed to load', '$1 미리보기 로드 실패'],
    [/^(.+?)结果已返回$/, '$1 result returned', '$1 결과가 반환되었습니다'],
    [/^生成成功，已返回(.+?)结果$/, 'Generation succeeded ($1 result returned)', '생성 성공 ($1 결과 반환)'],
    [/^data URL（长度\s*(\d+)）$/, 'data URL (length $1)', 'data URL (길이 $1)'],
    [/^\[大体积Base64已省略，长度=(\d+)\]$/, '[Large Base64 omitted, length=$1]', '[대용량 Base64 생략됨, 길이=$1]'],
    [/^\[数据URL已省略，长度=(\d+)\]$/, '[Data URL omitted, length=$1]', '[데이터 URL 생략됨, 길이=$1]'],
    [/^缓存配置测试成功，测试URL:\s*(.+)$/, 'Cache test passed, URL: $1', '캐시 설정 테스트 성공, 테스트 URL: $1'],
    [/^缓存配置测试成功$/, 'Cache config test passed', '캐시 설정 테스트 성공'],
    [/^请求\s*(\d+)\s*失败:\s*(.+)$/, 'Request #$1 failed: $2', '요청 #$1 실패: $2'],
    [/^请求\s*(\d+)\s*完成，当前\s*(\d+)\/(\d+)$/, 'Request #$1 done ($2/$3)', '요청 #$1 완료 ($2/$3)'],
    [/^\[(.+?)\]\s*并发测试开始，并发\s*(\d+)，总请求\s*(\d+)$/, '[$1] Load test started: concurrency $2, total $3', '[$1] 동시 테스트 시작: 동시성 $2, 총 요청 $3'],
    [/^\[(.+?)\]\s*并发测试完成，成功\s*(\d+)，失败\s*(\d+)，总耗时\s*(.+)$/, '[$1] Load test finished: $2 ok, $3 failed, total $4', '[$1] 동시 테스트 완료: 성공 $2, 실패 $3, 총 $4'],
    [/^\[(.+?)\]\s*开始流式请求$/, '[$1] Starting streaming request', '[$1] 스트리밍 요청 시작'],
    [/^\[(.+?)\]\s*模型:\s*(.+)$/, '[$1] Model: $2', '[$1] 모델: $2'],
    [/^\[(.+?)\]\s*完成，耗时\s*(.+)$/, '[$1] Completed in $2', '[$1] 완료 (소요: $2)'],
    [/^GET \/v1\/music\/clips\/(.+?)\/stems \(并行解码缓存各分轨\)\.\.\.$/, 'GET /v1/music/clips/$1/stems (decoding & caching stems)...', 'GET /v1/music/clips/$1/stems (스템 병렬 디코딩 및 캐싱 중)...'],
    [/^(.+?)\.\.\.\s*\[已截断，长度=(\d+)\]$/, '$1... [truncated, length=$2]', '$1... [잘림, 길이=$2]'],
    [/^(.+?)\s*\((\d+)首\)$/, '$1 ($2 tracks)', '$1 ($2곡)'],
  ];

  // Reverse lookup so translating already-translated preset strings or dynamic labels still works
  function detectInitialLang() {
    try {
      const q = new URLSearchParams(location.search).get('lang');
      if (q && SUPPORTED.includes(q.toLowerCase())) return q.toLowerCase();
    } catch (_) {}
    try {
      const saved = localStorage.getItem(STORAGE_KEY);
      if (saved && SUPPORTED.includes(saved)) return saved;
    } catch (_) {}
    const nav = (navigator.language || 'en').toLowerCase();
    if (nav.startsWith('ko')) return 'ko';
    if (nav.startsWith('zh')) return 'zh';
    return 'en';
  }

  function detectInitialTheme() {
    try {
      const q = new URLSearchParams(location.search).get('theme');
      if (q && THEMES.includes(q.toLowerCase())) return q.toLowerCase();
    } catch (_) {}
    try {
      const saved = localStorage.getItem(THEME_STORAGE_KEY);
      if (saved && THEMES.includes(saved)) return saved;
    } catch (_) {}
    try {
      if (window.matchMedia && window.matchMedia('(prefers-color-scheme: dark)').matches) {
        return 'dark';
      }
    } catch (_) {}
    return 'light';
  }

  let currentLang = detectInitialLang();
  let currentTheme = detectInitialTheme();
  const origText = new WeakMap();
  const origAttr = new WeakMap();
  const origValue = new WeakMap();
  const origTitle = document.title;
  let applying = false;

  function translateCore(src, lang) {
    if (!src || lang === 'zh' || !CJK_RE.test(src)) return src;
    const idx = lang === 'ko' ? 1 : 0;
    const trimmed = src.trim();
    if (!trimmed) return src;

    // 1. Exact match (preserving leading/trailing whitespace)
    const exact = DICT[trimmed];
    if (exact) {
      const lead = src.match(/^\s*/)[0];
      const trail = src.match(/\s*$/)[0];
      return lead + exact[idx] + trail;
    }

    // 2. Multi-line exact match (normalized \r\n -> \n)
    const normNl = trimmed.replace(/\r\n/g, '\n');
    if (normNl !== trimmed && DICT[normNl]) {
      return DICT[normNl][idx];
    }

    // 3. Collapsed-whitespace exact match (for HTML text wrapped across lines)
    const collapsed = trimmed.replace(/\s+/g, ' ');
    if (collapsed !== trimmed && DICT[collapsed]) {
      const lead = src.match(/^\s*/)[0];
      const trail = src.match(/\s*$/)[0];
      return lead + DICT[collapsed][idx] + trail;
    }

    // 4. Parameterized regex patterns
    for (let i = 0; i < PATTERNS.length; i++) {
      const [re, enRep, koRep] = PATTERNS[i];
      if (re.test(collapsed)) {
        const replaced = collapsed.replace(re, idx === 1 ? koRep : enRep);
        // Recursively translate any remaining nested CJK inside capture groups (e.g., preset name or duration)
        const finalStr = CJK_RE.test(replaced) ? translateFragments(replaced, lang) : replaced;
        const lead = src.match(/^\s*/)[0];
        const trail = src.match(/\s*$/)[0];
        return lead + finalStr + trail;
      }
    }

    // 5. Prefix match ("保存失败: <msg>")
    for (let i = 0; i < PREFIXES.length; i++) {
      const [pre, pair] = PREFIXES[i];
      if (collapsed.startsWith(pre)) {
        const rest = collapsed.slice(pre.length);
        const transRest = CJK_RE.test(rest) ? translateCore(rest, lang) : rest;
        const lead = src.match(/^\s*/)[0];
        const trail = src.match(/\s*$/)[0];
        return lead + pair[idx] + transRest + trail;
      }
    }

    // 6. Fragment fallback for mixed inline strings
    return translateFragments(src, lang);
  }

  function translateFragments(src, lang) {
    if (!CJK_RE.test(src)) return src;
    const idx = lang === 'ko' ? 1 : 0;
    let out = src;
    // Translate duration units embedded inside longer sentences
    out = out.replace(/(\d+(?:\.\d+)?)秒/g, idx === 1 ? '$1초' : '$1s');
    // Translate known preset names if embedded
    const keys = [
      '90年代城市流行', '深夜爵士微醺', '赛博朋克合成波', '午后治愈Lo-fi',
      '史诗交响乐章', '轻快日系和风', '可爱猫咪电音', '极简温暖钢琴',
      'FlowMusic 音乐生成', '未知错误', '未知账号', '未知', '主结果',
      '封面', '视频', '音频', '图片', '音乐', '媒体', '生成', '请求', '高清',
    ];
    for (let i = 0; i < keys.length; i++) {
      if (out.includes(keys[i]) && DICT[keys[i]]) {
        out = out.split(keys[i]).join(DICT[keys[i]][idx]);
      }
    }
    return out;
  }

  function translateTextNode(node) {
    if (!node || node.nodeType !== 3) return;
    const parent = node.parentElement;
    if (!parent) return;
    const tag = parent.tagName;
    if (tag === 'SCRIPT' || tag === 'STYLE' || tag === 'NOSCRIPT') return;
    if (parent.closest && parent.closest('[data-no-i18n]')) return;

    const val = node.nodeValue || '';
    if (!origText.has(node)) {
      if (!CJK_RE.test(val)) return;
      origText.set(node, val);
    } else if (CJK_RE.test(val) && currentLang !== 'zh') {
      // Dynamic JS rewrote this node with a new Chinese string -> update source
      origText.set(node, val);
    }

    const src = origText.get(node);
    const next = currentLang === 'zh' ? src : translateCore(src, currentLang);
    if (node.nodeValue !== next) {
      node.nodeValue = next;
    }
  }

  const ATTRS = ['placeholder', 'title', 'aria-label', 'alt'];

  function translateElement(el) {
    if (!el || el.nodeType !== 1) return;
    if (el.tagName === 'SCRIPT' || el.tagName === 'STYLE') return;
    if (el.hasAttribute && el.hasAttribute('data-no-i18n')) return;

    let map = origAttr.get(el);
    for (let i = 0; i < ATTRS.length; i++) {
      const attr = ATTRS[i];
      if (!el.hasAttribute(attr)) continue;
      const val = el.getAttribute(attr) || '';
      if (!map || !(attr in map)) {
        if (!CJK_RE.test(val)) continue;
        if (!map) {
          map = {};
          origAttr.set(el, map);
        }
        map[attr] = val;
      } else if (CJK_RE.test(val) && currentLang !== 'zh') {
        map[attr] = val;
      }
      const src = map[attr];
      const next = currentLang === 'zh' ? src : translateCore(src, currentLang);
      if (el.getAttribute(attr) !== next) {
        el.setAttribute(attr, next);
      }
    }

    // Translate default Chinese example values in textareas ONLY if user hasn't edited them
    if (el.tagName === 'TEXTAREA' && !el.dataset.fmUserEdited) {
      const val = el.value || '';
      if (!origValue.has(el)) {
        if (CJK_RE.test(val) && DICT[val.trim().replace(/\r\n/g, '\n')]) {
          origValue.set(el, val);
          el.addEventListener('input', function () {
            el.dataset.fmUserEdited = '1';
          }, { once: true });
        }
      }
      if (origValue.has(el)) {
        const src = origValue.get(el);
        const next = currentLang === 'zh' ? src : translateCore(src, currentLang);
        if (el.value !== next) {
          el.value = next;
        }
      }
    }
  }

  function walk(root) {
    if (!root) return;
    if (root.nodeType === 3) {
      translateTextNode(root);
      return;
    }
    if (root.nodeType === 1) {
      translateElement(root);
    }
    const walker = document.createTreeWalker(root, NodeFilter.SHOW_ELEMENT | NodeFilter.SHOW_TEXT);
    let cur = walker.nextNode();
    while (cur) {
      if (cur.nodeType === 3) translateTextNode(cur);
      else if (cur.nodeType === 1) translateElement(cur);
      cur = walker.nextNode();
    }
  }

  const SUN_SVG = '<svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><circle cx="12" cy="12" r="4"/><path d="M12 2v2M12 20v2M4.93 4.93l1.41 1.41M17.66 17.66l1.41 1.41M2 12h2M20 12h2M6.34 17.66l-1.41 1.41M19.07 4.93l-1.41 1.41"/></svg>';
  const MOON_SVG = '<svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M21 12.79A9 9 0 1 1 11.21 3 7 7 0 0 0 21 12.79z"/></svg>';

  function themeToggleLabel(theme, lang) {
    if (theme === 'dark') {
      if (lang === 'ko') return '라이트 모드로 전환';
      if (lang === 'zh') return '切换浅色模式';
      return 'Switch to light mode';
    }
    if (lang === 'ko') return '다크 모드로 전환';
    if (lang === 'zh') return '切换深色模式';
    return 'Switch to dark mode';
  }

  function applyThemeMeta(theme) {
    document.documentElement.dataset.theme = theme;
    document.documentElement.style.colorScheme = theme;
    const meta = document.querySelector('meta[name="theme-color"]');
    if (meta) {
      meta.setAttribute('content', theme === 'dark' ? '#09090B' : '#F3F5F8');
    }
  }

  function injectStyles() {
    if (document.getElementById('fm-i18n-style') || !document.head) return;
    const style = document.createElement('style');
    style.id = 'fm-i18n-style';
    style.textContent = `
      html[lang="ko"] body, html[lang="ko"] button, html[lang="ko"] input, html[lang="ko"] textarea, html[lang="ko"] select {
        font-family: "Pretendard Variable", Pretendard, -apple-system, BlinkMacSystemFont, "Apple SD Gothic Neo", "Noto Sans KR", "Malgun Gothic", "Segoe UI", sans-serif !important;
      }
      .fm-lang-sw {
        display: inline-flex;
        align-items: center;
        padding: 2px;
        border-radius: 8px;
        border: 1px solid #CBD5E1;
        background: #FFFFFF;
        gap: 2px;
        height: 30px;
        box-sizing: border-box;
      }
      body.embedded .fm-lang-sw { display: none !important; }
      .fm-lang-btn {
        border: 0;
        background: transparent;
        color: #475569;
        font-size: 11.5px;
        font-weight: 600;
        padding: 0 7px;
        height: 24px;
        border-radius: 6px;
        cursor: pointer;
        line-height: 1;
        transition: background-color .12s, color .12s;
        white-space: nowrap;
      }
      .fm-lang-btn:hover { background: #F1F5F9; color: #0F172A; }
      .fm-lang-btn[aria-pressed="true"] {
        background: #0F766E;
        color: #FFFFFF;
      }
      .fm-sw-sep {
        width: 1px;
        height: 14px;
        background: #E2E8F0;
        margin: 0 2px;
        flex-shrink: 0;
      }
      .fm-theme-btn {
        border: 0;
        background: transparent;
        color: #475569;
        width: 26px;
        height: 24px;
        padding: 0;
        border-radius: 6px;
        cursor: pointer;
        display: inline-flex;
        align-items: center;
        justify-content: center;
        transition: background-color .12s, color .12s;
        flex-shrink: 0;
      }
      .fm-theme-btn:hover { background: #F1F5F9; color: #0F172A; }

      /* ── Dark Mode Theme: Obsidian Studio (all 4 dashboard pages) ── */
      html[data-theme="dark"] {
        --bg: #09090B;
        --canvas: #09090B;
        --surface: #111114;
        --surface-subtle: #16161B;
        --surface-2: #16161B;
        --surface-hover: #1E1E25;
        --line: rgba(255,255,255,.08);
        --line-strong: rgba(255,255,255,.15);
        --text: #F4F4F6;
        --text-2: #A1A1AA;
        --text-3: #71717A;
        --ink: #F4F4F6;
        --ink-2: #A1A1AA;
        --ink-3: #71717A;
        --accent: #2DD4BF;
        --accent-hover: #5EEAD4;
        --accent-soft: rgba(45,212,191,.10);
        --accent-bd: rgba(45,212,191,.26);
        --accent-ring: rgba(45,212,191,.22);
        --brand: #2DD4BF;
        --brand-hover: #5EEAD4;
        --brand-soft: rgba(45,212,191,.10);
        --brand-bd: rgba(45,212,191,.26);
        --brand-ring: rgba(45,212,191,.22);
        --ok: #4ADE80;
        --ok-bg: rgba(34,197,94,.10);
        --ok-bd: rgba(74,222,128,.22);
        --info: #60A5FA;
        --info-bg: rgba(59,130,246,.10);
        --info-bd: rgba(96,165,250,.22);
        --warn: #FBBF24;
        --warn-bg: rgba(245,158,11,.10);
        --warn-bd: rgba(251,191,36,.22);
        --err: #FB7185;
        --err-bg: rgba(244,63,94,.11);
        --err-bd: rgba(251,113,133,.24);
        --shadow-sm: inset 0 1px 0 rgba(255,255,255,.04), 0 4px 18px rgba(0,0,0,.38);
        --shadow-sheet: -16px 0 48px rgba(0,0,0,.68);
      }

      /* Switcher in dark mode */
      html[data-theme="dark"] .fm-lang-sw {
        background: #141418;
        border-color: rgba(255,255,255,.10);
        box-shadow: inset 0 1px 0 rgba(255,255,255,.04);
      }
      html[data-theme="dark"] .fm-lang-btn,
      html[data-theme="dark"] .fm-theme-btn {
        color: #8E8E99;
      }
      html[data-theme="dark"] .fm-lang-btn:hover,
      html[data-theme="dark"] .fm-theme-btn:hover {
        background: rgba(255,255,255,.07);
        color: #F4F4F6;
      }
      html[data-theme="dark"] .fm-lang-btn[aria-pressed="true"] {
        background: rgba(45,212,191,.16);
        color: #5EEAD4;
        box-shadow: inset 0 0 0 1px rgba(45,212,191,.28);
      }
      html[data-theme="dark"] .fm-theme-btn {
        color: #FBBF24;
      }
      html[data-theme="dark"] .fm-theme-btn:hover {
        background: rgba(251,191,36,.12);
        color: #FDE68A;
      }
      html[data-theme="dark"] .fm-sw-sep {
        background: rgba(255,255,255,.10);
      }

      /* Global defaults, scrollbars & form controls */
      html[data-theme="dark"] *,
      html[data-theme="dark"] ::before,
      html[data-theme="dark"] ::after {
        border-color: rgba(255,255,255,.08);
      }
      html[data-theme="dark"] ::-webkit-scrollbar {
        width: 7px;
        height: 7px;
      }
      html[data-theme="dark"] ::-webkit-scrollbar-track {
        background: transparent;
      }
      html[data-theme="dark"] ::-webkit-scrollbar-thumb {
        background: rgba(255,255,255,.14);
        border-radius: 99px;
      }
      html[data-theme="dark"] ::-webkit-scrollbar-thumb:hover {
        background: rgba(255,255,255,.24);
      }
      html[data-theme="dark"] input:not([type="checkbox"]):not([type="radio"]):not([type="range"]),
      html[data-theme="dark"] textarea,
      html[data-theme="dark"] select {
        background-color: #0B0B0E;
        color: #F4F4F6;
        border-color: rgba(255,255,255,.12);
      }
      html[data-theme="dark"] .key-box input {
        background-color: transparent !important;
        border: 0 !important;
      }
      html[data-theme="dark"] select option {
        background: #141418;
        color: #F4F4F6;
      }
      html[data-theme="dark"] input::placeholder,
      html[data-theme="dark"] textarea::placeholder {
        color: #52525B;
      }

      /* Shared layout surfaces (manage.html & test.html) */
      html[data-theme="dark"] .sidebar {
        background: #0D0D10;
        border-right-color: rgba(255,255,255,.07);
      }
      html[data-theme="dark"] .logo-sq,
      html[data-theme="dark"] .auth-mark,
      html[data-theme="dark"] .brand-mark {
        background: linear-gradient(135deg, #14B8A6 0%, #0F766E 100%);
        box-shadow: inset 0 1px 0 rgba(255,255,255,.24), 0 2px 10px rgba(20,184,166,.26);
      }
      html[data-theme="dark"] .page-head {
        background: rgba(9,9,11,.78);
        border-bottom-color: rgba(255,255,255,.07);
      }
      html[data-theme="dark"] .nav-item.on {
        background: rgba(45,212,191,.10);
        color: #5EEAD4;
        box-shadow: inset 0 0 0 1px rgba(45,212,191,.18);
      }
      html[data-theme="dark"] .nav-item.on .nav-cnt {
        background: rgba(45,212,191,.18);
        color: #5EEAD4;
      }
      html[data-theme="dark"] .nav-cnt {
        background: rgba(255,255,255,.06);
        color: #A1A1AA;
      }
      html[data-theme="dark"] .live-pill {
        background: #141418;
        border-color: rgba(255,255,255,.09);
      }
      html[data-theme="dark"] .overview,
      html[data-theme="dark"] .workbench-shell,
      html[data-theme="dark"] .card {
        background: #111114;
        border-color: rgba(255,255,255,.08);
        box-shadow: inset 0 1px 0 rgba(255,255,255,.04), 0 4px 18px rgba(0,0,0,.38);
      }
      html[data-theme="dark"] .workbench-frame {
        background: #09090B;
        border-radius: 11px;
      }
      html[data-theme="dark"] #logDetailContent::-webkit-scrollbar-thumb {
        background: rgba(255,255,255,.16);
      }

      /* manage.html Tailwind utility overrides */
      html[data-theme="dark"] .bg-white,
      html[data-theme="dark"] .bg-background {
        background-color: #111114 !important;
      }
      html[data-theme="dark"] input.bg-background,
      html[data-theme="dark"] select.bg-background,
      html[data-theme="dark"] textarea.bg-background,
      html[data-theme="dark"] input.bg-white,
      html[data-theme="dark"] select.bg-white,
      html[data-theme="dark"] textarea.bg-white {
        background-color: #0B0B0E !important;
      }
      html[data-theme="dark"] button.bg-background,
      html[data-theme="dark"] a.bg-background,
      html[data-theme="dark"] button.bg-white,
      html[data-theme="dark"] a.bg-white {
        background-color: #18181D !important;
        color: #E4E4E7 !important;
        text-decoration: none !important;
        box-shadow: inset 0 1px 0 rgba(255,255,255,.04);
      }
      html[data-theme="dark"] button.bg-background:hover,
      html[data-theme="dark"] a.bg-background:hover,
      html[data-theme="dark"] button.bg-white:hover,
      html[data-theme="dark"] a.bg-white:hover {
        background-color: #22222A !important;
        border-color: rgba(255,255,255,.18) !important;
        color: #FFFFFF !important;
      }
      html[data-theme="dark"] .bg-blue-600 {
        background-color: rgba(59,130,246,.16) !important;
        color: #93C5FD !important;
        border: 1px solid rgba(96,165,250,.32) !important;
      }
      html[data-theme="dark"] .bg-blue-600:hover,
      html[data-theme="dark"] .hover\\:bg-blue-700:hover {
        background-color: rgba(59,130,246,.26) !important;
        color: #BFDBFE !important;
      }
      html[data-theme="dark"] .bg-green-600,
      html[data-theme="dark"] .bg-emerald-600 {
        background-color: rgba(34,197,94,.16) !important;
        color: #86EFAC !important;
        border: 1px solid rgba(74,222,128,.30) !important;
      }
      html[data-theme="dark"] .bg-green-600:hover,
      html[data-theme="dark"] .hover\\:bg-green-700:hover {
        background-color: rgba(34,197,94,.25) !important;
        color: #BBF7D0 !important;
      }
      html[data-theme="dark"] .bg-muted {
        background-color: #18181D !important;
      }
      html[data-theme="dark"] .bg-muted\\/10 {
        background-color: rgba(255,255,255,.02) !important;
      }
      html[data-theme="dark"] .bg-muted\\/20 {
        background-color: rgba(255,255,255,.035) !important;
      }
      html[data-theme="dark"] .bg-muted\\/30 {
        background-color: rgba(255,255,255,.045) !important;
      }
      html[data-theme="dark"] .bg-muted\\/50 {
        background-color: rgba(255,255,255,.06) !important;
      }
      html[data-theme="dark"] .bg-slate-100 {
        background-color: #1B1B21 !important;
      }
      html[data-theme="dark"] .bg-gray-200 {
        background-color: #27272F !important;
      }
      html[data-theme="dark"] .bg-primary,
      html[data-theme="dark"] .bg-teal-700 {
        background: linear-gradient(180deg, #14B8A6 0%, #0F766E 100%) !important;
        box-shadow: inset 0 1px 0 rgba(255,255,255,.20), 0 1px 3px rgba(0,0,0,.4) !important;
      }
      html[data-theme="dark"] .peer:checked ~ .peer-checked\\:bg-primary {
        background: #14B8A6 !important;
      }
      html[data-theme="dark"] .after\\:border-gray-300::after {
        border-color: #3F3F46 !important;
      }
      html[data-theme="dark"] .bg-teal-50 {
        background-color: rgba(45,212,191,.10) !important;
      }
      html[data-theme="dark"] .bg-emerald-50,
      html[data-theme="dark"] .bg-green-50 {
        background-color: rgba(34,197,94,.10) !important;
      }
      html[data-theme="dark"] .bg-blue-50,
      html[data-theme="dark"] .bg-blue-50\\/70 {
        background-color: rgba(59,130,246,.10) !important;
      }
      html[data-theme="dark"] .bg-amber-50,
      html[data-theme="dark"] .bg-yellow-50 {
        background-color: rgba(245,158,11,.10) !important;
      }
      html[data-theme="dark"] .bg-red-50 {
        background-color: rgba(244,63,94,.11) !important;
      }
      html[data-theme="dark"] .bg-red-100 {
        background-color: rgba(244,63,94,.18) !important;
      }

      html[data-theme="dark"] .border-border {
        border-color: rgba(255,255,255,.08) !important;
      }
      html[data-theme="dark"] .border-border\\/50 {
        border-color: rgba(255,255,255,.06) !important;
      }
      html[data-theme="dark"] .border-input {
        border-color: rgba(255,255,255,.14) !important;
      }
      html[data-theme="dark"] .border-teal-200 {
        border-color: rgba(45,212,191,.24) !important;
      }
      html[data-theme="dark"] .border-green-200 {
        border-color: rgba(74,222,128,.22) !important;
      }
      html[data-theme="dark"] .border-blue-200 {
        border-color: rgba(96,165,250,.22) !important;
      }
      html[data-theme="dark"] .border-amber-200,
      html[data-theme="dark"] .border-yellow-200 {
        border-color: rgba(251,191,36,.22) !important;
      }
      html[data-theme="dark"] .border-red-200 {
        border-color: rgba(251,113,133,.24) !important;
      }
      html[data-theme="dark"] .divide-border > :not([hidden]) ~ :not([hidden]) {
        border-color: rgba(255,255,255,.07) !important;
      }
      html[data-theme="dark"] .divide-border\\/50 > :not([hidden]) ~ :not([hidden]) {
        border-color: rgba(255,255,255,.05) !important;
      }

      html[data-theme="dark"] .text-foreground {
        color: #F4F4F6 !important;
      }
      html[data-theme="dark"] .text-muted-foreground {
        color: #9A9AA6 !important;
      }
      html[data-theme="dark"] .text-muted-foreground\\/60 {
        color: rgba(154,154,166,.65) !important;
      }
      html[data-theme="dark"] .text-slate-600 {
        color: #A1A1AA !important;
      }
      html[data-theme="dark"] .text-slate-700 {
        color: #D4D4D8 !important;
      }
      html[data-theme="dark"] .text-teal-700,
      html[data-theme="dark"] .text-teal-800 {
        color: #5EEAD4 !important;
      }
      html[data-theme="dark"] .text-emerald-700,
      html[data-theme="dark"] .text-green-700 {
        color: #4ADE80 !important;
      }
      html[data-theme="dark"] .text-blue-600,
      html[data-theme="dark"] .text-blue-700,
      html[data-theme="dark"] .text-blue-800 {
        color: #60A5FA !important;
      }
      html[data-theme="dark"] .text-amber-700,
      html[data-theme="dark"] .text-yellow-800 {
        color: #FBBF24 !important;
      }
      html[data-theme="dark"] .text-orange-600 {
        color: #FB923C !important;
      }
      html[data-theme="dark"] .text-red-600,
      html[data-theme="dark"] .text-red-700,
      html[data-theme="dark"] .text-rose-700 {
        color: #FB7185 !important;
      }

      html[data-theme="dark"] .hover\\:bg-accent:hover,
      html[data-theme="dark"] .hover\\:bg-muted:hover {
        background-color: rgba(255,255,255,.06) !important;
      }
      html[data-theme="dark"] .hover\\:bg-muted\\/30:hover {
        background-color: rgba(255,255,255,.035) !important;
      }
      html[data-theme="dark"] .hover\\:bg-muted\\/50:hover {
        background-color: rgba(255,255,255,.05) !important;
      }
      html[data-theme="dark"] .hover\\:bg-muted\\/60:hover {
        background-color: rgba(255,255,255,.07) !important;
      }
      html[data-theme="dark"] .hover\\:bg-primary\\/90:hover {
        background: linear-gradient(180deg, #2DD4BF 0%, #0D9488 100%) !important;
      }
      html[data-theme="dark"] .hover\\:bg-teal-50:hover,
      html[data-theme="dark"] .hover\\:bg-teal-100:hover {
        background-color: rgba(45,212,191,.16) !important;
      }
      html[data-theme="dark"] .hover\\:bg-blue-50:hover {
        background-color: rgba(59,130,246,.16) !important;
      }
      html[data-theme="dark"] .hover\\:bg-green-50:hover {
        background-color: rgba(34,197,94,.16) !important;
      }
      html[data-theme="dark"] .hover\\:bg-red-50:hover,
      html[data-theme="dark"] .hover\\:bg-red-200:hover,
      html[data-theme="dark"] .hover\\:bg-destructive\\/10:hover {
        background-color: rgba(244,63,94,.18) !important;
      }
      html[data-theme="dark"] .hover\\:text-foreground:hover {
        color: #FFFFFF !important;
      }
      html[data-theme="dark"] .hover\\:text-teal-800:hover {
        color: #99F6E4 !important;
      }
      html[data-theme="dark"] .hover\\:text-blue-700:hover {
        color: #93C5FD !important;
      }
      html[data-theme="dark"] .hover\\:text-green-700:hover {
        color: #86EFAC !important;
      }
      html[data-theme="dark"] .hover\\:text-red-600:hover,
      html[data-theme="dark"] .hover\\:text-red-700:hover,
      html[data-theme="dark"] .hover\\:text-destructive:hover {
        color: #FDA4AF !important;
      }
      html[data-theme="dark"] .bg-gray-900 {
        background-color: #1B1B22 !important;
        border: 1px solid rgba(255,255,255,.12);
      }
      html[data-theme="dark"] .border-t-gray-900 {
        border-top-color: #1B1B22 !important;
      }
      html[data-theme="dark"] .shadow-xl {
        box-shadow: inset 0 1px 0 rgba(255,255,255,.06), 0 24px 56px rgba(0,0,0,.65) !important;
      }

      /* test.html component overrides */
      html[data-theme="dark"] .btn {
        background: #18181D;
        border-color: rgba(255,255,255,.11);
        color: #E4E4E7;
        box-shadow: inset 0 1px 0 rgba(255,255,255,.04);
      }
      html[data-theme="dark"] .btn:hover {
        background: #222229;
        border-color: rgba(255,255,255,.18);
        color: #FFFFFF;
      }
      html[data-theme="dark"] .btn-primary {
        background: linear-gradient(180deg, #14B8A6 0%, #0F766E 100%);
        border-color: rgba(94,234,212,.35);
        color: #FFFFFF;
        box-shadow: inset 0 1px 0 rgba(255,255,255,.22), 0 2px 10px rgba(20,184,166,.22);
      }
      html[data-theme="dark"] .btn-primary:hover {
        background: linear-gradient(180deg, #2DD4BF 0%, #0D9488 100%);
        border-color: rgba(153,246,228,.45);
        color: #FFFFFF;
      }
      html[data-theme="dark"] .btn-danger {
        color: var(--err);
        border-color: var(--err-bd);
        background: rgba(244,63,94,.06);
      }
      html[data-theme="dark"] .btn-danger:hover {
        background: var(--err-bg);
      }
      html[data-theme="dark"] .seg {
        background: #0D0D10;
        border-color: rgba(255,255,255,.09);
      }
      html[data-theme="dark"] .seg button.on {
        background: linear-gradient(180deg, #14B8A6 0%, #0F766E 100%);
        color: #FFFFFF;
        box-shadow: inset 0 1px 0 rgba(255,255,255,.18);
      }
      html[data-theme="dark"] .key-box,
      html[data-theme="dark"] .fld input,
      html[data-theme="dark"] .fld textarea,
      html[data-theme="dark"] .fld select,
      html[data-theme="dark"] .chk-row {
        background: #0B0B0E;
        border-color: rgba(255,255,255,.11);
        color: #F4F4F6;
      }
      html[data-theme="dark"] .key-box:hover,
      html[data-theme="dark"] .fld input:hover,
      html[data-theme="dark"] .fld textarea:hover,
      html[data-theme="dark"] .fld select:hover,
      html[data-theme="dark"] .chk-row:hover {
        border-color: rgba(255,255,255,.18);
      }
      html[data-theme="dark"] .m-card,
      html[data-theme="dark"] .model-btn {
        background: #141418;
        border-color: rgba(255,255,255,.08);
      }
      html[data-theme="dark"] .m-card:hover,
      html[data-theme="dark"] .model-btn:hover {
        background: #1B1B21;
        border-color: rgba(255,255,255,.15);
      }
      html[data-theme="dark"] .m-card.on,
      html[data-theme="dark"] .model-btn.active {
        background: rgba(45,212,191,.09);
        border-color: rgba(45,212,191,.5);
        box-shadow: inset 0 0 0 1px rgba(45,212,191,.28);
      }
      html[data-theme="dark"] .clip-card {
        background: #141418;
        border-color: rgba(255,255,255,.07);
      }
      html[data-theme="dark"] .clip-card:hover {
        background: #1A1A20;
        border-color: rgba(255,255,255,.14);
      }
      html[data-theme="dark"] .clip-card.playing {
        background: rgba(45,212,191,.08);
        border-color: rgba(45,212,191,.42);
      }
      html[data-theme="dark"] .clip-thumb,
      html[data-theme="dark"] .deck-cover {
        background: #18181D;
        border-color: rgba(255,255,255,.10);
      }
      html[data-theme="dark"] .tag {
        background: rgba(255,255,255,.05);
        border-color: rgba(255,255,255,.09);
        color: #A1A1AA;
      }
      html[data-theme="dark"] .tag.ok {
        background: var(--ok-bg);
        border-color: var(--ok-bd);
        color: var(--ok);
      }
      html[data-theme="dark"] .tag.warn {
        background: var(--warn-bg);
        border-color: var(--warn-bd);
        color: var(--warn);
      }
      html[data-theme="dark"] .tag.err {
        background: var(--err-bg);
        border-color: var(--err-bd);
        color: var(--err);
      }
      html[data-theme="dark"] .tag.accent,
      html[data-theme="dark"] .tag.busy {
        background: var(--accent-soft);
        border-color: var(--accent-bd);
        color: #5EEAD4;
      }
      html[data-theme="dark"] .timeline-fill {
        background: rgba(45,212,191,.20);
      }
      html[data-theme="dark"] .deck {
        background: rgba(13,13,16,.88);
        border-top-color: rgba(255,255,255,.08);
        box-shadow: 0 -10px 32px rgba(0,0,0,.45);
      }
      html[data-theme="dark"] .deck-play {
        background: linear-gradient(180deg, #14B8A6 0%, #0F766E 100%);
        box-shadow: inset 0 1px 0 rgba(255,255,255,.22), 0 2px 10px rgba(20,184,166,.28);
      }
      html[data-theme="dark"] .deck-play:hover {
        background: linear-gradient(180deg, #2DD4BF 0%, #0D9488 100%);
      }
      html[data-theme="dark"] .log-term {
        background: #070709;
        border: 1px solid rgba(255,255,255,.08);
        color: #E4E4E7;
      }
      html[data-theme="dark"] .mask {
        background: rgba(0,0,0,.68);
        backdrop-filter: blur(3px);
      }
      html[data-theme="dark"] .sheet {
        background: #111114;
        border-left-color: rgba(255,255,255,.10);
      }
      html[data-theme="dark"] .toast {
        background: #1A1A21;
        border: 1px solid rgba(255,255,255,.12);
        box-shadow: 0 12px 32px rgba(0,0,0,.55);
      }
      html[data-theme="dark"] .toast.ok {
        background: #14532D;
        border-color: rgba(74,222,128,.35);
      }
      html[data-theme="dark"] .toast.err {
        background: #881337;
        border-color: rgba(251,113,133,.35);
      }

      /* login.html overrides */
      html[data-theme="dark"] .auth-page {
        background-color: #09090B;
        background-image:
          radial-gradient(ellipse 65% 45% at 50% 0%, rgba(45,212,191,.09), transparent 70%),
          radial-gradient(rgba(255,255,255,.07) 1px, transparent 1px);
        background-size: 100% 100%, 22px 22px;
      }
      html[data-theme="dark"] .auth-box {
        background: #111114;
        border-color: rgba(255,255,255,.09);
        box-shadow: inset 0 1px 0 rgba(255,255,255,.05), 0 24px 60px rgba(0,0,0,.62);
      }
      html[data-theme="dark"] .ver-pill {
        background: rgba(45,212,191,.10);
        border-color: rgba(45,212,191,.28);
        color: #5EEAD4;
      }
      html[data-theme="dark"] .auth-fld input {
        background: #0B0B0E;
        border-color: rgba(255,255,255,.11);
        color: #F4F4F6;
      }
      html[data-theme="dark"] .auth-submit {
        background: linear-gradient(180deg, #14B8A6 0%, #0F766E 100%);
        color: #FFFFFF;
        box-shadow: inset 0 1px 0 rgba(255,255,255,.22), 0 4px 14px rgba(20,184,166,.22);
      }
      html[data-theme="dark"] .auth-submit:hover {
        background: linear-gradient(180deg, #2DD4BF 0%, #0D9488 100%);
      }
      html[data-theme="dark"] .auth-err {
        background: rgba(244,63,94,.12);
        border-color: rgba(251,113,133,.28);
        color: #FDA4AF;
      }

      /* guest.html overrides */
      html[data-theme="dark"] .topbar {
        background: rgba(9,9,11,.80);
        border-bottom-color: rgba(255,255,255,.07);
      }
      html[data-theme="dark"] .viz-box {
        background: #0C0C0F;
      }
      html[data-theme="dark"] .viz-overlay {
        background: rgba(9,9,11,.86);
      }
      html[data-theme="dark"] .preset-chip {
        background: #16161B;
        border-color: rgba(255,255,255,.09);
        color: #A1A1AA;
      }
      html[data-theme="dark"] .preset-chip:hover {
        background: rgba(45,212,191,.10);
        border-color: rgba(45,212,191,.28);
        color: #5EEAD4;
      }
      html[data-theme="dark"] .config-banner {
        background: rgba(245,158,11,.10);
        border-color: rgba(251,191,36,.28);
        color: #F4F4F6;
      }
      html[data-theme="dark"] .config-banner-title {
        color: #FCD34D;
      }
      html[data-theme="dark"] .config-banner-sub {
        color: #A1A1AA;
      }
      html[data-theme="dark"] .config-banner-meta {
        color: #71717A;
      }
    `;
    document.head.appendChild(style);
  }

  function renderSwitchers() {
    const labels = [
      ['ko', '한국어'],
      ['en', 'EN'],
      ['zh', '中文'],
    ];
    document.querySelectorAll('[data-fm-lang-switcher]').forEach(function (mount) {
      mount.setAttribute('data-no-i18n', '1');
      if (!mount.classList.contains('fm-lang-sw')) {
        mount.classList.add('fm-lang-sw');
        mount.setAttribute('role', 'group');
        mount.setAttribute('aria-label', 'Language & Theme');
      }
      if (!mount.childElementCount) {
        labels.forEach(function (item) {
          const btn = document.createElement('button');
          btn.type = 'button';
          btn.className = 'fm-lang-btn';
          btn.dataset.lang = item[0];
          btn.textContent = item[1];
          btn.addEventListener('click', function () {
            setLang(item[0]);
          });
          mount.appendChild(btn);
        });
        const sep = document.createElement('span');
        sep.className = 'fm-sw-sep';
        sep.setAttribute('aria-hidden', 'true');
        mount.appendChild(sep);

        const themeBtn = document.createElement('button');
        themeBtn.type = 'button';
        themeBtn.className = 'fm-theme-btn';
        themeBtn.addEventListener('click', function () {
          toggleTheme();
        });
        mount.appendChild(themeBtn);
      }
      mount.querySelectorAll('.fm-lang-btn').forEach(function (btn) {
        btn.setAttribute('aria-pressed', btn.dataset.lang === currentLang ? 'true' : 'false');
      });
      const themeBtn = mount.querySelector('.fm-theme-btn');
      if (themeBtn) {
        const lbl = themeToggleLabel(currentTheme, currentLang);
        themeBtn.setAttribute('aria-label', lbl);
        themeBtn.setAttribute('title', lbl);
        themeBtn.setAttribute('aria-pressed', currentTheme === 'dark' ? 'true' : 'false');
        themeBtn.innerHTML = currentTheme === 'dark' ? SUN_SVG : MOON_SVG;
      }
    });
  }

  function syncIframes(lang) {
    document.querySelectorAll('iframe').forEach(function (frame) {
      try {
        if (frame.contentWindow) {
          frame.contentWindow.postMessage({ type: 'FLOWMUSIC_SET_LANG', lang: lang }, window.location.origin);
        }
      } catch (_) {}
    });
  }

  function syncIframesTheme(theme) {
    document.querySelectorAll('iframe').forEach(function (frame) {
      try {
        if (frame.contentWindow) {
          frame.contentWindow.postMessage({ type: 'FLOWMUSIC_SET_THEME', theme: theme }, window.location.origin);
        }
      } catch (_) {}
    });
  }

  function setTheme(theme, broadcast, persist) {
    if (!THEMES.includes(theme)) return;
    currentTheme = theme;
    if (persist !== false) {
      try {
        localStorage.setItem(THEME_STORAGE_KEY, theme);
      } catch (_) {}
    }
    applyThemeMeta(theme);
    renderSwitchers();
    if (broadcast !== false) {
      syncIframesTheme(theme);
    }
  }

  function toggleTheme() {
    setTheme(currentTheme === 'dark' ? 'light' : 'dark');
  }

  function applyAll() {
    if (applying) return;
    applying = true;
    try {
      applyThemeMeta(currentTheme);
      document.documentElement.lang = currentLang === 'zh' ? 'zh-CN' : currentLang;
      document.title = currentLang === 'zh' ? origTitle : translateCore(origTitle, currentLang);
      if (document.body) {
        walk(document.body);
      }
      renderSwitchers();
    } finally {
      applying = false;
    }
  }

  function setLang(lang, broadcast) {
    if (!SUPPORTED.includes(lang)) return;
    currentLang = lang;
    try {
      localStorage.setItem(STORAGE_KEY, lang);
    } catch (_) {}
    applyAll();
    if (broadcast !== false) {
      syncIframes(lang);
    }
  }

  // Wrap window.alert and window.confirm so dialogs are translated too
  const nativeAlert = window.alert.bind(window);
  const nativeConfirm = window.confirm.bind(window);
  window.alert = function (msg) {
    return nativeAlert(translateCore(String(msg == null ? '' : msg), currentLang));
  };
  window.confirm = function (msg) {
    return nativeConfirm(translateCore(String(msg == null ? '' : msg), currentLang));
  };

  // Cross-tab & parent<->iframe sync
  window.addEventListener('storage', function (ev) {
    if (ev.key === STORAGE_KEY && ev.newValue && SUPPORTED.includes(ev.newValue) && ev.newValue !== currentLang) {
      setLang(ev.newValue, false);
    }
    if (ev.key === THEME_STORAGE_KEY && ev.newValue && THEMES.includes(ev.newValue) && ev.newValue !== currentTheme) {
      setTheme(ev.newValue, false, false);
    }
  });
  window.addEventListener('message', function (ev) {
    if (ev.origin !== window.location.origin) return;
    if (ev.data && ev.data.type === 'FLOWMUSIC_SET_LANG' && SUPPORTED.includes(ev.data.lang)) {
      setLang(ev.data.lang, false);
    }
    if (ev.data && ev.data.type === 'FLOWMUSIC_SET_THEME' && THEMES.includes(ev.data.theme)) {
      setTheme(ev.data.theme, false, false);
    }
  });

  // Follow OS dark-mode changes if user hasn't saved an explicit choice
  try {
    if (window.matchMedia) {
      const mq = window.matchMedia('(prefers-color-scheme: dark)');
      const onSchemeChange = function (ev) {
        try {
          if (localStorage.getItem(THEME_STORAGE_KEY)) return;
        } catch (_) {}
        setTheme(ev.matches ? 'dark' : 'light', true, false);
      };
      if (mq.addEventListener) mq.addEventListener('change', onSchemeChange);
      else if (mq.addListener) mq.addListener(onSchemeChange);
    }
  } catch (_) {}

  function startObserver() {
    if (!document.body) return;
    const obs = new MutationObserver(function (mutations) {
      if (applying || currentLang === 'zh') return;
      applying = true;
      try {
        for (let i = 0; i < mutations.length; i++) {
          const m = mutations[i];
          if (m.type === 'characterData') {
            translateTextNode(m.target);
          } else if (m.type === 'attributes') {
            translateElement(m.target);
          } else if (m.type === 'childList') {
            for (let j = 0; j < m.addedNodes.length; j++) {
              walk(m.addedNodes[j]);
            }
          }
        }
      } finally {
        applying = false;
      }
    });
    obs.observe(document.body, {
      subtree: true,
      childList: true,
      characterData: true,
      attributes: true,
      attributeFilter: ATTRS,
    });
  }

  function bindIframeSync() {
    document.querySelectorAll('iframe').forEach(function (frame) {
      if (frame.dataset.fmSyncBound) return;
      frame.dataset.fmSyncBound = '1';
      frame.addEventListener('load', function () {
        syncIframes(currentLang);
        syncIframesTheme(currentTheme);
      });
    });
  }

  // Apply theme & styles immediately to avoid flash of light theme
  applyThemeMeta(currentTheme);
  injectStyles();

  function boot() {
    injectStyles();
    applyAll();
    bindIframeSync();
    startObserver();
  }

  window.FlowMusicI18n = {
    getLang: function () { return currentLang; },
    setLang: setLang,
    getTheme: function () { return currentTheme; },
    setTheme: setTheme,
    toggleTheme: toggleTheme,
    t: function (text) { return translateCore(String(text == null ? '' : text), currentLang); },
    apply: applyAll,
  };
  window.FlowMusicTheme = {
    get: function () { return currentTheme; },
    set: setTheme,
    toggle: toggleTheme,
  };

  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', boot);
  } else {
    boot();
  }
})();
