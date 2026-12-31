import sse from "k6/x/sse";
import { check } from "k6";
import { Trend } from "k6/metrics";

const directTtft = new Trend("direct_mock_ttft_ms", true);

const TARGET_URL = __ENV.TARGET_URL || "http://mock_provider:8001/v1/chat/completions";
const VUS = parseInt(__ENV.VUS || "500", 10);
const DURATION = __ENV.DURATION || "1m";

export const options = {
  vus: VUS,
  duration: DURATION,
};

export default function () {
  const start = Date.now();
  let firstContentRecorded = false;

  const res = sse.open(
    TARGET_URL,
    {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        model: "gpt-4o-mini",
        messages: [{ role: "user", content: "Direct mock baseline." }],
        max_tokens: 16,
        stream: true,
        stream_options: { include_usage: true },
      }),
    },
    function (client) {
      client.on("event", function (event) {
        if (event.data === "[DONE]") {
          client.close();
          return;
        }
        if (!firstContentRecorded && event.data) {
          try {
            const obj = JSON.parse(event.data);
            const delta = obj.choices && obj.choices[0] && obj.choices[0].delta;
            if (delta && delta.content) {
              firstContentRecorded = true;
              directTtft.add(Date.now() - start);
            }
          } catch (_) {
            // ignore
          }
        }
      });
    }
  );

  check(res, { "direct status 200": (r) => r && r.status === 200 });
}
