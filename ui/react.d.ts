import type { DetailedHTMLProps, HTMLAttributes } from "react";
import type { FairlaneUi, FairlaneUiAttributes } from "fairlane-ui";

declare module "react" {
  namespace JSX {
    interface IntrinsicElements {
      "fairlane-ui": DetailedHTMLProps<HTMLAttributes<FairlaneUi>, FairlaneUi> &
        FairlaneUiAttributes &
        Partial<Pick<FairlaneUi, "headers">>;
    }
  }
}
