/** Attributes of `<fairlane-ui>`. */
export interface FairlaneUiAttributes {
  /** The address where the app has mounted Fairlane, such as `/admin/jobs`. */
  api: string;
  /** Show only the work of this tenant. The guard still decides about every request. */
  tenant?: string;
  /** Show only the work that was started for this user. */
  owner?: string;
  /** Without it the page follows the `color-scheme` of the app. */
  theme?: "light" | "dark";
  /** `include` sends the login cookie to an API on another origin. */
  credentials?: "include" | "same-origin";
}

type Headers = HeadersInit | (() => HeadersInit | Promise<HeadersInit>);

/** The `<fairlane-ui>` element. Importing the package defines it. */
export class FairlaneUi extends HTMLElement {
  /** Headers for every request, for an app whose login is not a cookie. */
  headers: Headers;
  /** Load again what the page shows. Filters, the open job and the place in the list stay. */
  reload(): Promise<void>;
}

declare global {
  interface HTMLElementTagNameMap {
    "fairlane-ui": FairlaneUi;
  }
}
