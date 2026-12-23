# Brigade

Orchestrator chạy local cho một người dùng. Bạn dựng một "team" gồm lead / dev / reviewer, mỗi thành viên là một
CLI chính chủ (Claude Code, Codex CLI, Antigravity CLI) dùng subscription sẵn có. Team tự đi hết luồng:

```
plan (các dev đề xuất) → lead duyệt ⇄ dev sửa plan → dev code → reviewer review ⇄ dev sửa → push + MR → lead tổng kết
                         ↘ hỏi bạn khi cần                     ↘ hỏi bạn khi quá số vòng
```

Mỗi thành viên giữ session riêng (giống mở nhiều cửa sổ terminal). Ví dụ Claude vừa làm lead vừa làm reviewer
thì là 2 session Claude độc lập.

## Chạy

```bash
cd ~/personal/brigade
./start.sh                # → http://127.0.0.1:8765
./start.sh --port 9000    # đổi port
```

Cần: `uv`, `git`, và các CLI đã đăng nhập sẵn trong terminal (`claude`, `codex`, `agy`).
Để tạo MR thì cần `glab` (GitLab) hoặc `gh` (GitHub) đã `auth login`.

## UI

- **Tài khoản** (trang mở đầu, không phụ thuộc team): kiểm tra từng CLI đã cài chưa, version nào, đã đăng nhập chưa
  (`claude auth status`, `codex login status`, `agy models`).
  - Nút *Đăng nhập* mở Terminal chạy lệnh login (`claude auth login` / `codex login` / `agy`).
  - Với agy, nút kiểm tra đồng thời lấy danh sách model thật của tài khoản.
  - Không bắt buộc đăng nhập đủ: ở trang Team chỉ chọn được provider đã đăng nhập.
    Run chỉ bị chặn nếu team dùng provider chưa đăng nhập.
  - Bên dưới là **danh mục model** có version: tên, ID truyền vào CLI, các mức effort.
- **Team**: sơ đồ lead → dev / reviewer. Thêm hoặc xoá thành viên (trong giới hạn của `config/providers.yaml`),
  chọn provider, model (hiện rõ version và ID), mức **effort** và file rules cho từng người. Sửa rules ngay trên UI. Chỉnh cài đặt luồng.
- **Runs**: giao task (repo local, base branch, tiêu đề, mô tả) và xem danh sách các lần chạy.
- **Chi tiết run**:
  - Pipeline đang ở bước nào.
  - Mỗi lượt của từng thành viên là một thẻ. Tab *Diễn biến* stream live tool call và tin nhắn. Tab *Kết quả* là
    câu trả lời cuối. Tab *Prompt* là đúng prompt đã gửi.
  - Bấm vào một thành viên ở cột trái để chỉ xem session của người đó.
  - Khi team cần bạn, khung vàng hiện ra để bạn trả lời, duyệt hoặc chọn plan, hay cho thêm vòng sửa.

## Cấu trúc

```
config/providers.yaml   provider, danh sách model, giới hạn số người mỗi role, flag CLI theo role
teams/*.yaml            các team (UI đọc và ghi vào đây)
rules/*.md              rules riêng cho từng thành viên, được chèn vào prompt
prompts/*.md            template prompt cho từng bước (sửa thoải mái; biến dạng {{var}})
brigade/adapters.py     gọi claude -p / codex exec / agy -p, parse stream JSON
brigade/engine.py       state machine của pipeline, git worktree, MR
brigade/server.py       FastAPI + SSE
static/index.html       UI (không cần build)
runs/<id>/              state.json, events.jsonl, artifacts/, prompts/, raw/ (stdout gốc của CLI), worktree/
```

## Tool (AWS, Athena, Python, MCP…)

- Khai báo trong `config/tools.yaml` (có mẫu `aws` (mặc định chỉ Athena, chọn được toàn bộ AWS CLI), `python`, cùng ví dụ MCP Slack đang để comment).
  Khai báo **không** có nghĩa là cấp quyền.
- **Cấp khi giao task**: trong form "Giao việc mới" và form giao tiếp, tick tool, chọn role được dùng
  (lead / dev / reviewer), rồi nhập tham số (AWS profile, region, workgroup…).
  Nút ↻ cạnh tham số lấy danh sách thật: workgroup Athena của profile (kèm ENABLED/DISABLED, output location),
  các Python interpreter trên máy, kể cả venv của repo. Có thể gõ đường dẫn tuỳ ý.
- **Bước "Kiểm tra quyền"** chạy trước plan:
  1. Orchestrator tự kiểm tra, không tốn quota:
     - lấy credential tạm thời bằng `aws configure export-credentials --profile …`, xem **còn bao nhiêu phút**;
     - chạy lệnh check (`aws sts get-caller-identity`, `aws athena get-work-group`, thử `SELECT 1`).
  2. Lead chạy thử từng tool từ bên trong agent, rồi báo `TOOL <id>: OK | FAIL`.
  3. Có lỗi, hoặc credential còn ít hơn timeout của một bước: run **dừng chờ bạn**. Bạn có nút *Đăng nhập*
     (mở Terminal chạy `aws sso login --profile …`), *Kiểm tra lại & chạy tiếp*, hoặc *Bỏ tool lỗi*.
- **Trong lúc chạy**: credential được lấy mới trước mỗi bước. Nếu hết hạn, hoặc agent gặp lỗi `ExpiredToken`
  giữa chừng, run dừng chờ bạn đăng nhập lại, rồi **chạy lại đúng bước đó** với session cũ.
- **Cách cô lập**:
  - Agent chỉ nhận credential tạm qua biến môi trường. `AWS_CONFIG_FILE` trỏ vào file rỗng, nên agent không đọc
    được profile nào khác. Thành viên không được cấp AWS thì không có credential nào.
  - Claude Code chỉ được chạy đúng các lệnh trong `allow` (ví dụ `Bash(aws athena *)`).
  - Codex được bật network cho sandbox khi tool cần mạng.
  - MCP được cấp theo từng run cho Claude Code (`--mcp-config`) và Codex (`-c mcp_servers…`). agy chưa hỗ trợ.
- Ở tab Tài khoản, phần "Tool & credential" cho phép kiểm tra nhanh và đăng nhập trước khi giao việc.

### Giá trị mặc định của bạn (.env)

Brigade đọc `.env` trong thư mục Brigade (không đọc `.env` của repo), chỉ các key `BRIGADE_<TOOL>_<PARAM>`:

```
BRIGADE_AWS_PROFILE=my-readonly-profile
BRIGADE_AWS_REGION=us-east-1
BRIGADE_ATHENA_WORKGROUP=my-workgroup
BRIGADE_JIRA_SITE=your-company.atlassian.net
```

Ưu tiên: giá trị trên task > default tools của team > biến môi trường shell > `.env` > tự dò (AWS_PROFILE,
`aws configure get region`, `git config user.email`, host của glab) > `config/tools.yaml`. Athena dùng lại
profile/region của AWS nếu chưa khai riêng. Nút **Save as default** trên UI ghi vào file này.
Không để secret ở đây; file này không được đưa vào env của agent.

### Jira, GitLab, GitHub và hành động ghi ra ngoài

- **GitLab / GitHub**: dùng `glab` / `gh` bạn đã đăng nhập sẵn. **Jira & Confluence**: Connections → Connect
  (đăng nhập Atlassian trên trình duyệt như connector của Claude; refresh token nằm trong macOS Keychain).
- Agent nhận các tool này qua **MCP server `brigade`** (`bin/brigade_mcp.py`): Claude qua `--mcp-config`, Codex qua
  `-c mcp_servers…`, agy qua `.agents/mcp_config.json` trong worktree của task. Server không cầm token và không ra
  mạng: nó hỏi Brigade qua socket cục bộ (`runs/.agent.sock`) với khoá riêng của từng member; Brigade chạy `glab`/`gh`
  hoặc gọi Atlassian bằng login của bạn và chỉ cho tool đọc đi qua. `bin/glab.py`, `bin/gh.py`, `bin/atlassian.py`
  là đường dự phòng khi một CLI không nạp được MCP.
- Sandbox của lead/reviewer/researcher không còn ra mạng GitLab/GitHub/Atlassian và không đọc được file login của
  `glab`, `gh`, AWS SSO.

Agent chỉ được đọc. Comment Jira/MR/PR hay chuyển trạng thái ticket: lead đề xuất trong báo cáo cuối,
bạn bấm Approve trong panel **Proposed actions** thì Brigade mới thực hiện.

## Python env và pre-commit hook

- Agent và git hook **không** chạy bằng Python của Brigade (venv mà `uv run` chèn vào PATH bị loại ra).
  Nếu repo có `.venv` / `venv` thì env đó được kích hoạt. Có thể chỉ định env khác khi giao task
  ("Python env của repo"), hoặc sửa ở đầu trang run.
- Commit bị pre-commit hook chặn: dev nhận output của hook để tự sửa và commit lại, tối đa `hook_fix_attempts`
  lần (mặc định 2). Vẫn fail thì run dừng chờ bạn: *Chạy lại bước này* (thử commit lại, ví dụ sau khi bạn sửa
  môi trường) hoặc *Commit bỏ qua hook (--no-verify)*. Không gọi lại dev để code lại từ đầu.

## Huỷ, tiếp tục và giao tiếp

- **Huỷ**: agent đang chạy bị dừng ngay. Plan, commit và session của từng thành viên vẫn được giữ.
- **Tiếp tục** (run đã huỷ): chạy lại từ đúng bước bị huỷ, có thể kèm chỉ đạo thêm. Nếu đã "Dọn worktree" thì
  worktree được tạo lại từ branch.
- **Giao tiếp** (run đã xong): nhập yêu cầu mới, chọn có làm bước plan hay không (bỏ qua cho sửa nhỏ).
  - Team làm trên **cùng branch** và **cùng session**, nên nhớ lượt trước.
  - Reviewer chỉ review phần thay đổi của lượt mới. Lead tổng kết trên toàn bộ diff.
  - Nếu đã có MR: chỉ `git push` (MR tự cập nhật) rồi thêm một comment tóm tắt lượt mới (`glab mr note` / `gh pr comment`).
- **Chạy lại bước này**: khi một bước lỗi hoặc server restart giữa chừng.
- Mọi lượt đều nằm trong cùng một run. Mỗi thẻ bước có nhãn `#lượt`, đầu trang có danh sách các lượt giao tiếp
  và tổng kết của từng lượt.

## Model & effort

Danh mục trong `config/providers.yaml` được tra theo docs chính thức ngày 2026-12-16:

| Provider | Model (ID) | Effort truyền vào CLI |
|---|---|---|
| Claude Code | Opus 5.5 (`claude-opus-5-5`), Sonnet 5.5 (`sonnet`), Haiku 5.5 (`claude-haiku-5-5`), Fable 5.2 / 5.1 (`claude-fable-5-2`, `claude-fable-5-1`; có thể tính vào usage credits) | `--effort low…max` |
| Codex CLI | GPT-6.3 Astra (`gpt-6.3-astra`), GPT-6.2 Sol (`gpt-6.2-sol`), GPT-6.1 Terra (`gpt-6.1-terra`), GPT-6 Luna (`gpt-6-luna`) | `-c model_reasoning_effort=low…xhigh` |
| Antigravity | Gemini 4 Neon / Hydrogen / Carbon. Slug có sẵn mức effort, ví dụ `gemini-4-neon-high` | nằm trong slug |

Model đổi nhanh. Khi CLI báo model không tồn tại, sửa file này hoặc chọn "custom…" trên UI.
Với agy, bấm "Kiểm tra + lấy danh sách model" để lấy đúng slug của tài khoản (lưu vào `config/models_cache.json`).

## Lead tự điều phối (mặc định)

Khi tạo task để **Type = Auto**: bạn chỉ mô tả yêu cầu (dán link MR, ticket, nguồn data nếu có). Lead đọc yêu cầu và
quyết định:
- **Playbook**: build, quick fix, research, report (file/dashboard), review MR, hoặc fix (sửa findings sau review).
- **Ai làm và bao nhiêu người** trong team (team là nguồn lực; lead không gọi người thừa), việc riêng cho từng người,
  team brief kèm tiêu chí "Done when", và có cần research trước không.
- Ở cuối, lead tự kiểm tra kết quả theo tiêu chí đó rồi mới báo cáo. Với report, lead có thể trả về cho làm lại
  (setting "Lead's redo passes").

Follow-up cũng qua lead: lead đọc mọi thứ đã làm, chọn playbook mới và có thể gọi thêm người.

**Review lead's staffing** (ô tick khi tạo task / follow-up, mặc định theo setting của team): lead dừng lại trình phương
án (playbook, người, việc, brief) để bạn Approve, sửa trực tiếp rồi chạy, hoặc gửi lại kèm góp ý.

Giới hạn cứng không đổi dù lead quyết gì: quyền theo role, số vòng tối đa, test command do app chạy, và hỏi bạn trước khi
push lên MR có sẵn. Muốn ép loại task thì chọn Type khác Auto.

**Resources**: khi tạo task hoặc follow-up, thêm file/thư mục tài liệu ngoài repo (gõ đường dẫn, chọn file, hoặc kéo thả).
Mặc định app **copy** một bản snapshot vào `runs/<id>/resources/` và đặt vào worktree ở `.brigade-res/` (git bỏ qua, agent
chỉ đọc). Thư mục lớn (> 300 MB) hoặc chọn **Link** thì agent đọc thẳng từ đường dẫn gốc (Claude được cấp `--add-dir`).
Bỏ qua `.git`, venv, cache và file > 100 MB. Trang Team có "Default resources" để gắn vào mọi task của team.

**Output**: chọn output mong muốn (Merge request, Worktree, Report, Dashboard, Review findings, Answer only); lead lập kế
hoạch theo đó, app kiểm tra cuối task và hiện "Expected → delivered". Worktree được đặt cạnh repo ở
`<repo>.worktrees/<branch>`.

**Deliverables**: với playbook report, các file (HTML dashboard, CSV, md, notebook…) nằm ở mục Deliverables của task, mở
ngay trong app (chạy trong sandbox, không gọi được API của app) hoặc tải về. Lưu tại `runs/<id>/outputs/`.

## Role, focus và loại task

**Role** (giới hạn trong `config/providers.yaml` → `roles`): lead (bắt buộc), researcher, dev, tester, reviewer
(đều tuỳ chọn). Nhiệm vụ chung của role nằm trong `prompts/*.md`; từng member thêm **Focus** riêng trên trang Team,
ví dụ 2 reviewer: một người "logic và edge case", một người "convention của repo". Reviewer chỉ được ra
BLOCKER/MAJOR trong focus của mình, ngoài focus tối đa là MINOR.

- **Researcher**: tìm tài liệu, paper, kiểm tra data (nếu được cấp tool Athena…), không sửa code. Chạy khi lead
  trả `DECISION: RESEARCH` ở bước duyệt plan, hoặc luôn chạy trước khi plan (setting "Research before planning").
  Claude researcher có WebSearch/WebFetch; Codex researcher chạy read-only và có thể không có web search.
- **Tester**: sau khi dev code xong, viết test theo brief/plan một cách độc lập. Chỉ file test được giữ lại
  (orchestrator hoàn tác mọi thay đổi khác), sau đó test command chạy và dev sửa nếu fail.

**Loại task** (chọn khi tạo task):

| Loại | Cần | Luồng |
|---|---|---|
| Build | dev | (research) → plan → lead duyệt → code → (tester) → test gate → (review ⇄ fix) → MR → summary |
| Quick fix | dev | code → test gate → MR → summary (không plan, không review) |
| Research | researcher | research → lead viết câu trả lời. Không code, không branch, không MR |
| Review MR | reviewer | review MR/branch có sẵn (URL, `!123` hoặc tên branch) → lead gộp findings. Không sửa, không post gì |

**Lead intake**: mọi task (trừ Quick fix, có thể bật) bắt đầu bằng việc lead đọc request: hỏi bạn nếu thiếu thông tin,
viết team brief, quyết định có cần research, và giao việc riêng cho từng member (cộng thêm vào focus cố định).

**Sửa sau khi review**: trên task Review MR, gửi follow-up kiểu "sửa luôn các findings". Lead nhận ra cần sửa code
(`FIX: yes`), dev sửa trên một branch local từ code của MR, test command chạy, reviewer review lại phần sửa, rồi app
**hỏi bạn trước khi push** lên branch nguồn của MR (không force push). Team cần có dev: thêm dev ở trang Team và tick
"Use the latest team config" khi gửi follow-up.

## Cách hoạt động

- Mỗi run tạo **git worktree riêng** trên một branch tạm `brigade/<run-id>` (lead đổi sang tên theo convention của repo trước khi push) trong `runs/<id>/worktree`, nên không đụng vào
  thư mục làm việc của bạn. Xong việc thì bấm "Dọn worktree": thư mục bị xoá, branch vẫn giữ lại.
- Reviewer đọc **diff thật** (`git diff base..HEAD`), không chỉ đọc báo cáo của dev. Nếu reviewer lỡ sửa file,
  orchestrator tự hoàn tác.
- Reviewer phải kết thúc bằng `VERDICT: APPROVE` hoặc `VERDICT: CHANGES`. Có nhiều reviewer thì tất cả phải APPROVE.
- Có nhiều dev thì mỗi dev viết plan riêng, lead chọn một người triển khai.
- `plan_gate`: `lead` (lead duyệt, hỏi bạn khi cần), `human` (bạn duyệt), `skip` (bỏ bước plan, dùng cho task nhỏ).
- Mọi trạng thái nằm trong `runs/<id>/state.json`. Restart server thì run đang chờ bạn vẫn còn nguyên. Run đang chạy
  dở sẽ chuyển sang chờ bạn bấm "Chạy lại bước này".

## Lưu ý về subscription và quota

- Chương trình chỉ gọi **CLI chính chủ** làm subprocess. Không đọc hay dùng lại token.
- `claude -p` chạy bằng đăng nhập subscription nên tính vào limit của gói, giống dùng interactive.
  Orchestrator xoá `ANTHROPIC_API_KEY` (và các API key khác) khỏi env của agent, để CLI không chuyển sang tính tiền API.
  Số "$" trên trang task là giá quy đổi theo API do Claude Code tự báo, không phải tiền bị trừ.
- agy headless dùng chung quota với interactive. Nếu `agy -p` không trả output khi chạy qua pipe, hãy update agy
  (các bản cũ có lỗi mất stdout khi không có TTY).

## Kiểm tra trước lần chạy thật đầu tiên

Các adapter viết theo docs headless của từng CLI. Lần đầu nên:

1. Chạy một task nhỏ với team chỉ dùng 1 provider, rồi xem tab *Diễn biến* và file `runs/<id>/raw/*.jsonl`.
2. Kiểm model slug: `agy models`. Với Codex, đặt model trong ô custom nếu không muốn dùng mặc định.
3. Nếu CLI đổi flag thì sửa `role_args` trong `config/providers.yaml`, hoặc hàm `build()` trong `adapters.py`.

Quyền mặc định (sửa trong `config/providers.yaml`):

| | dev | reviewer / lead |
|---|---|---|
| claude | `acceptEdits` + cho phép Bash | `dontAsk`, chỉ Read/Grep/Glob/git diff |
| codex | `--sandbox workspace-write` | `--sandbox read-only` |
| agy | `--dangerously-skip-permissions` (chỉ trong worktree) | mặc định, được dặn không sửa file |
