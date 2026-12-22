import { AntiHookComponent, bind } from "@react-carburetor/core";
import type { ChangeEvent } from "react";
import type { BatchQuestion } from "../../domain/types";
import {
  deliveryLabel,
  phaseLabel,
  questionAnswerPayload,
  questionBinding,
  questionOffered,
  shouldRefreshOnResult,
  type QuestionBinding,
} from "./batchControl/batchControls";

/** Payload of one batch_answer frame (echoes the displayed snapshot). */
export type QuestionAnswerPayload = ReturnType<typeof questionAnswerPayload>;

/** Props of the exact-question answer form. */
interface IBatchQuestionFormProps {
  question: BatchQuestion;
  sessionID: string;
  complete: boolean;
  onSubmit: (payload: QuestionAnswerPayload) => Promise<string>;
  onStale: () => void;
}

/** Local state of the form: the draft and the binding captured at show time. */
interface IBatchQuestionFormState {
  draft: string;
  binding: QuestionBinding;
  busy: boolean;
  rebind: boolean;
}

/**
 * Thin shell over batchControl/questionForm: renders the question text, its
 * phase label, a draft input and one submit button. The draft binds to the
 * ref+revision displayed when the form was shown; a later snapshot never
 * re-syncs an editing draft. A submit while a frame is in flight (or a lost
 * reply) sends at most one frame; double click is one frame.
 */
export class BatchQuestionForm extends AntiHookComponent<IBatchQuestionFormProps, IBatchQuestionFormState> {
  public state: IBatchQuestionFormState = {
    draft: "",
    binding: questionBinding(this.props.question),
    busy: false,
    rebind: false,
  };

  /**
   * Stores the typed draft.
   *
   * @param event - the input change event
   */
  @bind
  protected onDraftChange(event: ChangeEvent<HTMLInputElement>): void {
    this.setState({ draft: event.target.value });
  }

  /** Click handler of the Answer button. */
  @bind
  protected onAnswer(): void {
    void this.submitWith(this.props.onSubmit, this.props.onStale);
  }

  /**
   * Sends at most one frame: a submit while busy is ignored. A stale or
   * unknown verdict discards the draft, rebinds to the current question and
   * asks for a status refresh.
   *
   * @param send - sends the payload, resolves with the result string
   * @param onStale - requests a status refresh
   */
  public async submitWith(
    send: (payload: QuestionAnswerPayload) => Promise<string>,
    onStale: () => void,
  ): Promise<void> {
    if (this.state.busy) return;
    // A stale/unknown verdict rebinds to the CURRENT question at resend
    // time: the refreshed snapshot has replaced props.question by then,
    // while a draft still editing keeps its displayed-snapshot binding.
    const binding = this.state.rebind ? questionBinding(this.props.question) : this.state.binding;
    if (this.state.rebind) this.setState({ binding, rebind: false });
    this.setState({ busy: true });
    try {
      const result = await send(questionAnswerPayload(binding, this.props.sessionID, this.state.draft));
      if (shouldRefreshOnResult(result)) {
        // Stale/unknown: discard the draft and rebind at resend time.
        this.setState({ draft: "", rebind: true });
      }
      // Any verdict re-reads status so the phase label reflects it.
      onStale();
    } catch {
      // A lost reply keeps the draft; the next snapshot rebinds if stale.
    } finally {
      this.setState({ busy: false });
    }
  }

  /** Renders the question, its phase label and, when offered, the form. */
  public render() {
    const { question, complete } = this.props;
    const { draft, busy } = this.state;
    const offered = questionOffered(question, complete);
    const label = question.answer ? deliveryLabel(question.answer) : phaseLabel(question.phase);
    return (
      <div
        data-test-id="batch-question"
        data-batch-question={question.nodeID}
        data-question-revision={question.routeRevision}
        className="ml-4 border-l border-accent px-2"
      >
        <div>{question.question}</div>
        {question.options?.length ? (
          <div className="text-text-subtle">Options: {question.options.join(", ")}</div>
        ) : null}
        {label && (
          <span data-test-id="batch-question-phase" className="text-text-subtle">
            {label}
          </span>
        )}
        <span data-test-id="batch-question-revision" className="text-text-subtle">
          Revision {question.routeRevision}
        </span>
        {question.answer?.detail && (
          <div data-test-id="batch-question-detail" className="text-text-subtle">
            {question.answer.detail}
          </div>
        )}
        {offered && (
          <div className="flex items-center gap-2 py-1">
            <input
              aria-label={`Answer for ${question.nodeID}`}
              data-batch-answer={question.nodeID}
              value={draft}
              onChange={this.onDraftChange}
            />
            <button type="button" disabled={busy} onClick={this.onAnswer}>
              {busy ? "Answering…" : "Answer"}
            </button>
          </div>
        )}
      </div>
    );
  }
}
