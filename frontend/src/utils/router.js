import { useSyncExternalStore } from "react";

// Hash based routing: the Web UI is served from S3 with no rewrite rules
export const currentPath = () => window.location.hash.replace(/^#/, "") || "/";

const subscribe = callback => {
  window.addEventListener("hashchange", callback);
  return () => window.removeEventListener("hashchange", callback);
};

export const usePath = () => useSyncExternalStore(subscribe, currentPath);

export const navigate = path => {
  window.location.hash = path;
};
