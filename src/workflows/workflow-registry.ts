/**
 * Workflows are deliberately registered in code for now.
 *
 * This keeps execution controlled and testable.
 * Later, this can evolve into DB-backed or config-backed definitions,
 * but the orchestration layer should not need to change.
 */
export type WorkflowType = 'DOCUMENT_ANALYSIS';

export type StepType =
  | 'VALIDATE_INPUT'
  | 'PREPARE_UNITS'
  | 'PROCESS_UNITS'
  | 'COMBINE_RESULTS'
  | 'FINALIZE';

export const WORKFLOW_DEFINITIONS: Record<WorkflowType, StepType[]> = {
  DOCUMENT_ANALYSIS: [
    'VALIDATE_INPUT',
    'PREPARE_UNITS',
    'PROCESS_UNITS',
    'COMBINE_RESULTS',
    'FINALIZE',
  ],
};
