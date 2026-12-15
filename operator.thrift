namespace * abstraction.download.operators
include "../abstraction-job/acceptance.thrift"

typedef string timestamp (write = "rfc3339-micros", read = "rfc3339-wide")

// The person's view of every app's downloads, on the job provider endpoint:
// one row per unit of work that holds a download, naming the app that asked,
// with the live rate, ETA, class and waiting reason the download service
// measures, and the raise behind the Panel's "Download now" (DL-O1 to DL-O4).
encoding json {
  escape = "minimal"
  indent = "2"
  map_keys = "utf8-bytes"
  numbers = "integer-decimal"
  opaque = "verbatim"
  terminator = "newline"
  duplicate_keys = "refuse"
  depth_limit = "64"
}
refusal {
  1: malformed (stage = "grammar")
  2: bad_string (stage = "grammar")
  3: number_spelling (stage = "grammar")
  4: wrong_type (stage = "grammar")
  5: depth_exceeded (stage = "grammar")
  6: duplicate_key (stage = "grammar")
  7: bad_timestamp (stage = "grammar")
  8: duplicate_field (stage = "structure")
  9: unknown_field (stage = "structure")
 10: missing_field (stage = "structure")
 11: bad_enum (stage = "structure")
 12: bad_value (stage = "structure")
 13: trailing_bytes (stage = "document")
}

// The rights actions the download operator enforces (DL-O1). Each names the
// resource abstraction.download/operator@1.
const list<string> resource_actions = ["abstraction.download/operator.read", "abstraction.download/schedule.raise", "abstraction.download/operation.restart", "abstraction.download/partial.delete"] (catalogue = "closed", closed_by = "DL-O1")

// The record extensions a raise (DL-O3) and a restart (DL-O5) write. The
// runtime alone writes them.
const list<string> raise_extensions = ["abstraction.download/raised@1", "abstraction.download/restarted@1"]

// DownloadRow.source: where a unit's bytes came from (DL-O6).
const list<string> source_words = ["archive", "this_pc", "internet", "mixed"]

// DownloadRow.refusal: the egress rule that refused the download, DL-G1 to DL-G6.
const list<string> refusal_rules = ["scheme", "credential", "redirect", "address", "local_network", "refused_host"]

struct DownloadRow {
  1: required acceptance.OperationRef head
  2: required bool group
  3: required string application_title (length = "1..128", pattern = "no_control")
  4: required acceptance.WorkState state
  5: required acceptance.WorkProgress progress
  6: required i64 operations (range = "1..256")
  7: required bool complete
  8: required string schedule_class (length = "1..32")
  9: required bool raised
  10: required bool paused
  11: required bool cancellation_requested
  12: optional i64 bytes_per_second (omit = "zero", range = "0..9223372036854775807")
  13: optional i64 seconds_left (omit = "zero", range = "0..9223372036854775807")
  14: optional string waiting (omit = "zero", length = "..64")
  15: optional string reason (omit = "zero", length = "..64")
  16: optional string label (omit = "absent", length = "1..256")
  17: optional acceptance.WorkFailure failure (omit = "absent")
  18: optional string refusal (omit = "zero", length = "..32")
  19: optional timestamp updated_at (omit = "zero")
  20: optional string digest (omit = "zero", length = "..135", pattern = "ascii_lower_token")
  21: optional i64 partial_bytes (omit = "zero", range = "0..9223372036854775807")
  22: optional string source (omit = "zero", length = "..16")
} (unknown_fields = "refuse", doc="One unit of work holding a download job (DL-O2). Head, group, state, progress, complete, cancellation_requested, label and failure are the JOB-Y10 unit's. Application_title is the display title of the application that submitted the unit, never a path, account or subject. Operations counts the unit's download jobs. Schedule_class is the highest class among its unfinished downloads, and raised is true when the person raised it (DL-O3). Paused is true when every unfinished download carries pause intent. Bytes_per_second sums the DL-R59 rates of its transferring downloads; seconds_left is its bytes left at that rate, zero when unknown. Waiting is the first unfinished download's word with pool:ahead:<n> in full (DL-R60), and reason its plain words (DL-O4). Refusal is the egress rule from refusal_rules that failed the unit. Updated_at is when the unit last changed: for a unit that ended, when it ended. Digest names the content of a unit that holds one completed download. Partial_bytes sums the bytes its ended downloads keep in OA's work folder, and source is a source_words word for where its bytes came from (DL-O6). A row carries no host, locator, credential name, path, subject or account.")

struct DownloadPage {
  1: required acceptance.InventoryOutcome outcome
  2: required list<DownloadRow> rows (length = "..64")
  3: required string next (length = "0..128")
  4: required bool complete
} (document = "true", unknown_fields = "refuse", doc="Rows of every caller scope's units that hold a download, each once at its head, in ListAccountUnits' weak traversal order. Only page carries rows; an empty page that scanned records still advances. A noncomplete page always has a next cursor; complete pages have empty next. Refusals carry no rows, empty next and complete=false (DL-O2).")

enum RestartOutcome {
  1: restarted
  2: unfinished
  3: complete
  4: unsupported
  5: invalid
  6: unknown
  7: forbidden
  8: unavailable
  9: app_removed
  10: not_permitted
} (unknown = "grant", reader = "display")

struct RestartResult {
  1: required RestartOutcome outcome
  2: optional acceptance.OperationRef operation (omit = "absent")
  3: optional i64 kept_bytes (omit = "zero", range = "0..9223372036854775807")
  4: optional string reason (omit = "zero", length = "..200", pattern = "no_control")
} (unknown_fields = "refuse", doc="restarted carries the successor's head operation id and the bytes it continues from. app_removed means the application that asked for the download was removed, and its work starts no more. not_permitted means the application's permission to download is off; reason says which permission and where the person turns it on. reason is display-grade text, never a path. unfinished means a download in the unit has not ended: resume or raise it instead. complete means every download in the unit was delivered. unsupported means the unit holds no download.")

enum DeletePartialOutcome {
  1: deleted
  2: nothing_kept
  3: unfinished
  4: in_use
  5: unsupported
  6: invalid
  7: unknown
  8: forbidden
  9: unavailable
} (unknown = "grant", reader = "display")

struct DeletePartialResult {
  1: required DeletePartialOutcome outcome
  2: optional i64 freed (omit = "zero", range = "0..9223372036854775807")
  3: optional string reason (omit = "zero", length = "..200", pattern = "no_control")
} (unknown_fields = "refuse", doc="deleted carries the bytes removed. reason is display-grade text, never a path: on forbidden it names where the person can act. nothing_kept means the unit's ended downloads keep no bytes in OA's work folder. unfinished means a download in the unit has not ended: cancel it first. in_use means a live download is reading those bytes (DL-R28) or the archive writer is copying them.")

service DownloadOperator {
  DownloadPage ListDownloads(1: string cursor (length = "0..128"), 2: i64 limit) (readonly = "true", doc="List the units of work holding a download, of every caller scope, one row per unit at its head, under ListAccountUnits' limit, session, replay and gap rules; limit is 1..64 rows. The cursor is bound to the caller and to this listing, and never continues another listing nor theirs it. Each call reads at most 256 records, counting every node of every unit it scans, skipped units included; a page ends at a unit boundary. Each call is gated by abstraction.download/operator.read on resource abstraction.download/operator@1 before any record is read (DL-O2). An earlier runtime serves no abstraction.download/operator@1: resolution finds no provider, or its endpoint answers unknown_service.")
  acceptance.OperatorIntent RaiseOperation(1: acceptance.OperationRef operation_id) (idempotent = "true", doc="Raise every unfinished download in the unit holding this id to interactive, outside its application's limit of four interactive jobs (DL-R52), as the Panel's Download now does. The id follows CancelOperation's rules, and the raise reaches what PauseOperation reaches. It leaves intent unchanged and cannot be lowered. Unsupported: the unit holds no unfinished download. Each call is gated by abstraction.download/schedule.raise on resource abstraction.download/operator@1 before any record is read (DL-O3). An earlier runtime serves no abstraction.download/operator@1: resolution finds no provider, or its endpoint answers unknown_service.")
  RestartResult RestartOperation(1: acceptance.OperationRef operation_id) (idempotent = "true", doc="Start the unit's cancelled or failed downloads again as new jobs in the same owner's scope, each continuing from the proven bytes its predecessor kept. The unit is reached under CancelOperation's id rules. Each successor records abstraction.download/restarted@1 naming the job it continues. Its sources are tried in the order any download's are, the person's download archive first. A cancelled download starts again only through this call. Gated by abstraction.download/operation.restart on resource abstraction.download/operator@1 before any record is read (DL-O5).")
  DeletePartialResult DeletePartial(1: acceptance.OperationRef operation_id) (idempotent = "true", doc="Delete the bytes and checkpoints the unit's ended downloads keep in OA's work folder. A partial beside an application's own destination is the application's and stays. A later RestartOperation starts from the archive or from zero. Gated by abstraction.download/partial.delete on resource abstraction.download/operator@1 before any record is read (DL-O7).")
} (wire_name = "abstraction.download/operator@1", doc="The person's account-wide view of downloads and their raise, on the job provider endpoint. Every call asks the configured rights decision, with no cached permit; with none every call is forbidden, and a decision that cannot be obtained is unavailable and reads or changes nothing (DL-O1).")
