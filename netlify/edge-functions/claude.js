// 필로톡 → Google Gemini API 중계 (API 키는 Netlify 환경 변수에만 있고 화면 코드에는 없음)
// 화면은 Anthropic 형식의 스트림을 기대하므로, Gemini 응답을 같은 형식으로 바꿔서 돌려준다.
const DEFAULT_MODELS = ["gemini-3.8-flash", "gemini-3.5-flash-lite", "gemini-3.1-flash-lite"];
const MAX_CHARS = 80000;

const json = (status, body) =>
  new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json; charset=utf-8" } });

const sse = (obj) => `data: ${JSON.stringify(obj)}\n\n`;

export default async (request) => {
  if (request.method !== "POST") return json(405, { code: "method_not_allowed" });

  // 다른 사이트에서 이 중계를 몰래 쓰지 못하게 같은 주소에서 온 요청만 받음
  const origin = request.headers.get("origin");
  if (origin && new URL(origin).host !== new URL(request.url).host) return json(403, { code: "forbidden" });

  const key = Netlify.env.get("GEMINI_API_KEY");
  if (!key) return json(500, { code: "no_key", message: "GEMINI_API_KEY가 설정되지 않았어요." });

  let body;
  try { body = await request.json(); } catch { return json(400, { code: "bad_request" }); }
  const messages = Array.isArray(body?.messages) ? body.messages : null;
  if (!messages || !messages.length || messages.length > 60) return json(400, { code: "bad_request" });
  let total = 0;
  for (const m of messages) {
    if (!m || (m.role !== "user" && m.role !== "assistant") || typeof m.content !== "string") return json(400, { code: "bad_request" });
    total += m.content.length;
  }
  if (total > MAX_CHARS) return json(413, { code: "too_large" });

  const contents = messages.map((m) => ({ role: m.role === "assistant" ? "model" : "user", parts: [{ text: m.content }] }));
  const wanted = Math.min(Number(body.max_tokens) || 2048, 2048);
  // 생각(추론) 토큰도 출력 한도에 포함되므로 여유 있게 잡는다
  const payload = JSON.stringify({ contents, generationConfig: { maxOutputTokens: Math.min(wanted * 4, 8192) } });

  // 환경 변수 GEMINI_MODEL을 쓰면 그 모델을 먼저 시도하고, 안 되면 기본 목록으로 넘어감
  const custom = (Netlify.env.get("GEMINI_MODEL") || "").trim();
  const models = custom ? [custom, ...DEFAULT_MODELS.filter((m) => m !== custom)] : DEFAULT_MODELS;

  let upstream, lastStatus = 500, lastText = "";
  for (const model of models) {
    try {
      upstream = await fetch(`https://generativelanguage.googleapis.com/v1beta/models/${model}:streamGenerateContent?alt=sse`, {
        method: "POST",
        headers: { "content-type": "application/json", "x-goog-api-key": key },
        body: payload,
      });
    } catch (e) {
      return json(502, { code: "upstream_error", message: String(e).slice(0, 200) });
    }
    if (upstream.ok) break;
    lastStatus = upstream.status;
    lastText = (await upstream.text()).slice(0, 300);
    upstream = null;
    // 모델이 없거나(404) 한도가 찼으면(429) 다음 모델로 넘어감
    if (lastStatus !== 404 && lastStatus !== 429) break;
  }

  if (!upstream) {
    const keyBad = lastStatus === 403 || (lastStatus === 400 && /API key/i.test(lastText));
    const code = lastStatus === 429 || lastStatus === 503 ? "rate_limited" : keyBad ? "bad_key" : "upstream_error";
    return json(lastStatus, { code, message: lastText });
  }

  // Gemini 스트림 → Anthropic 형식 스트림으로 변환
  const enc = new TextEncoder(), dec = new TextDecoder();
  let buf = "", truncated = false;
  const handle = (line, ctl) => {
    if (!line.startsWith("data:")) return;
    let ev;
    try { ev = JSON.parse(line.slice(5).trim()); } catch { return; }
    if (ev.error) { ctl.enqueue(enc.encode(sse({ type: "error", error: { type: ev.error.code === 429 || ev.error.code === 503 ? "overloaded_error" : "api_error", message: ev.error.message } }))); return; }
    const cand = ev.candidates && ev.candidates[0];
    if (!cand) return;
    for (const p of (cand.content && cand.content.parts) || []) {
      if (typeof p.text === "string" && p.text && !p.thought) ctl.enqueue(enc.encode(sse({ type: "content_block_delta", index: 0, delta: { type: "text_delta", text: p.text } })));
    }
    if (cand.finishReason === "MAX_TOKENS") truncated = true;
  };
  const stream = upstream.body.pipeThrough(new TransformStream({
    transform(chunk, ctl) {
      buf += dec.decode(chunk, { stream: true });
      const lines = buf.split("\n"); buf = lines.pop();
      for (const l of lines) handle(l.replace(/\r$/, ""), ctl);
    },
    flush(ctl) {
      if (buf) handle(buf.replace(/\r$/, ""), ctl);
      ctl.enqueue(enc.encode(sse({ type: "message_delta", delta: { stop_reason: truncated ? "max_tokens" : "end_turn" } })));
      ctl.enqueue(enc.encode(sse({ type: "message_stop" })));
    },
  }));
  return new Response(stream, { headers: { "content-type": "text/event-stream; charset=utf-8", "cache-control": "no-store" } });
};

export const config = { path: "/api/claude" };
