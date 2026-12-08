package com.modcron.nodes.soar;

/**
 * An error answer from the SOAR server. SOAR answers errors as {@code {"error": "message"}} with a
 * 4xx or 5xx status and has no separate error code, so the status is the code.
 */
final class SoarException extends Exception {
  private final int status;

  SoarException(int status, String message) {
    super(message);
    this.status = status;
  }

  int status() {
    return status;
  }

  /** Text for the error record: the status and the message SOAR gave. */
  String describe() {
    return "SOAR answered " + status + ": " + getMessage();
  }
}
