import sse from "k6/x/sse";
import { check } from "k6";
import { Trend } from "k6/metrics";

const ttftTrend = new Trend("tokengate_ttft_ms", true);

const TARGET_URL = __ENV.TARGET_URL || "http://nginx:8080/v1/chat/completions";
const API_KEY = __ENV.API_KEY || "gw_placeholder_key";
const VUS = parseInt(__ENV.VUS || "500", 10);
const DURATION = __ENV.DURATION || "10m";

export const options = __ENV.DURATION
  ? {
      vus: VUS,
      duration: DURATION,
    }
  : {
      stages: [
        { duration: "1m", target: VUS },
        { duration: "10m", target: VUS },
        { duration: "1m", target: Math.floor(VUS * 1.2) },
        { duration: "30s", target: 0 },
      ],
    };

export default function () {
  const start = Date.now();
  let firstContentRecorded = false;

  const params = {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      Authorization: `Bearer ${API_KEY}`,
    },
    body: JSON.stringify({
      model: "gpt-4o-mini",
      messages: [{ role: "user", content: "Stream a short response for load test." }],
      max_tokens: 16,
      stream: true,
      stream_options: { include_usage: true },
    }),
  };

  const res = sse.open(TARGET_URL, params, function (client) {
    client.on("event", function (event) {
      if (event.data === "[DONE]") {
        client.close();
        return;
      }
      if (!firstContentRecorded && event.data) {
        try {
          const obj = JSON.parse(event.data);
          const delta = obj.choices && obj.choices[0] && obj.choices[0].delta;
          if (delta && (delta.content || delta.tool_calls)) {
            firstContentRecorded = true;
            ttftTrend.add(Date.now() - start);
          }
        } catch (_) {
          // ignore partial/non-JSON
        }
      }
    });

    client.on("error", function () {
      client.close();
    });
  });

  check(res, {
    "status is 200": (r) => r && r.status === 200,
    "received first content token": () => firstContentRecorded,
  });
}
