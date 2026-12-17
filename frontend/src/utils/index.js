export const formatErrorMessage = e => {
  if (e && e.response) {
    const message = e.response.data?.Message || e.response.data?.message;
    return message || `Unknown error (${e.response.status} status code)`;
  }

  return e ? e.toString() : "Unknown error";
};

export const isArray = x => Array.isArray(x);

export const isEmpty = x =>
  x === null ||
  isUndefined(x) ||
  (isArray(x)
    ? x.length === 0
    : typeof x === "string"
    ? x.trim() === ""
    : false);

export const isIdValid = x => {
  const idRegex = /^[a-zA-Z0-9]+$/;
  return idRegex.test(x);
};

export const isRoleArnValid = x => {
  const arnRegex =
    /^arn:(aws[a-zA-Z-]*)?:iam::\d{12}:role\/S3F2DataAccessRole$/;
  return arnRegex.test(x);
};

export const sortBy = (obj, key) =>
  obj.sort((a, b) => (a[key] > b[key] ? 1 : a[key] < b[key] ? -1 : 0));

export const daysSinceDateTime = x => {
  const now = new Date();
  const from = x ? new Date(x * 1000) : now;
  const aDay = 24 * 60 * 60 * 1000;
  return parseInt((now - from) / aDay, 10);
};

export const formatDateTime = x => (x ? new Date(x * 1000).toUTCString() : "-");

export const formatFileSize = x => {
  const units = ["bytes", "KB", "MB", "GB", "TB", "PB", "EB", "ZB", "YB"];

  if (x === 1) return "1 byte";

  let l = 0;
  let n = parseInt(x, 10) || 0;

  while (n >= 1024 && ++l) n = n / 1024;

  return n.toFixed(n < 10 && l > 0 ? 1 : 0) + " " + units[l];
};

export const isUndefined = x => typeof x === "undefined";

export const withDefault = (x, formatter = () => x) =>
  isEmpty(x) ? "-" : formatter(x);

export const isJobActive = status =>
  ["RUNNING", "QUEUED", "FORGET_COMPLETED_CLEANUP_IN_PROGRESS"].includes(
    status
  );

export const jobStatusType = status => {
  switch (status) {
    case "COMPLETED":
      return "success";
    case "QUEUED":
      return "pending";
    case "RUNNING":
    case "FORGET_COMPLETED_CLEANUP_IN_PROGRESS":
      return "in-progress";
    default:
      return "error";
  }
};

export const last = x => (x.length > 0 ? x[x.length - 1] : null);

const trimTrailingSlash = x => x.replace(/\/+$/, "");
const trimLeadingSlash = x => x.replace(/^\/+/, "");

export const repoUrl = x => {
  const baseUrl = trimTrailingSlash(
    import.meta.env.VITE_REPO_URL.replace("git+", "").replace(".git", "")
  );
  const path = trimLeadingSlash(x);
  return trimTrailingSlash(`${baseUrl}/${path}`);
};

export const docsUrl = x => repoUrl(`blob/master/docs/${trimLeadingSlash(x)}`);

export const findMin = (arr, key) =>
  arr.reduce((prev, curr) => (prev[key] < curr[key] ? prev : curr));

export const toggleValue = (values, value, selected) =>
  selected
    ? values.includes(value)
      ? values
      : [...values, value]
    : values.filter(x => x !== value);
