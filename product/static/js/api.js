// API client: /api/v1/health, /api/v1/score, /api/v1/demo. Results are returned to the caller and kept in
// FPR.state (memory only); nothing is written to localStorage, sessionStorage or cookies.
"use strict";

(function (FPR) {
  class ApiError extends Error {
    constructor(status, message, fetchHint) {
      super(message);
      this.status = status;
      this.fetchHint = fetchHint || null;
    }
  }
  FPR.ApiError = ApiError;

  async function request(url, options) {
    let res;
    try {
      res = await fetch(url, { cache: "no-store", ...options });
    } catch (e) {
      throw new ApiError(0, "The local server is not reachable. Is `python -m product` still running?");
    }
    let body = null;
    try {
      body = await res.json();
    } catch (e) {
      body = null;
    }
    if (!res.ok) {
      const d = body && body.detail;
      if (d && typeof d === "object" && !Array.isArray(d)) throw new ApiError(res.status, d.message || "Request failed", d.fetch);
      if (Array.isArray(d)) throw new ApiError(res.status, d.map((x) => x.msg || String(x)).join("; "));
      throw new ApiError(res.status, d ? String(d) : `Request failed (HTTP ${res.status})`);
    }
    return body;
  }

  FPR.api = {
    health: () => request("/api/v1/health"),

    /** file: a File; showNames: the "Show player names from the file" switch (pseudonymise = !showNames). */
    scoreFile(file, showNames) {
      const form = new FormData();
      form.append("file", file, file.name);
      form.append("pseudonymise", showNames ? "false" : "true");
      form.append("include_moves", "true");
      form.append("include_running", "true");
      return request("/api/v1/score", { method: "POST", body: form });
    },

    /** The demo event (always pseudonymised by the server). */
    demo() {
      const form = new FormData();
      form.append("include_moves", "true");
      form.append("include_running", "true");
      return request("/api/v1/demo", { method: "POST", body: form });
    },
  };
})(window.FPR);
