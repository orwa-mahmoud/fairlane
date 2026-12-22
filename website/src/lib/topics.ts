/** The parts that features and guides are arranged in, in reading order. */
export const TOPICS = {
  Features: {
    capacity: "Fairness and capacity",
    safety: "Safe work",
    time: "Scheduling",
    operation: "Operations",
    admin: "Admin page",
  },
  Guides: {
    choosing: "Choose a queue",
    frameworks: "Frameworks and tests",
    reliability: "Reliability",
    resources: "CPU, memory and connections",
    scheduling: "Scheduling",
    tasks: "Common jobs",
    production: "Production",
  },
} as const;

export type Section = keyof typeof TOPICS;
