package com.modcron.nodes.soar;

/** Help texts the node types share. */
final class Help {
  private Help() {}

  static final String SERVICE =
      "The SOAR service to use: the address of the SOAR server. Create it under Services. The"
          + " secrets (webhook, bot webhook, table key, caller key) are named in the node, not in"
          + " the service.";

  /** The line the help of every node type on SOAR's older APIs ends with. */
  static final String OLDER_API =
      " Uses SOAR's older remote API; for new flows use the integration nodes (SOAR Bot"
          + " (integration), SOAR Group, SOAR Action).";

  static final String RESULT_PATH =
      "Where the result is written. Must be under payload, or the payload itself.";
}
