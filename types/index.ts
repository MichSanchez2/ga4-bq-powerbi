export type Priority = 'low' | 'medium' | 'high';
export type TaskStatus = 'pending' | 'in_progress' | 'completed';
export type HabitFrequency = 'daily' | 'weekdays' | 'weekends' | 'custom';
export type CalendarView = 'day' | 'week' | 'month';
export type EmotionalState = 'calm' | 'motivated' | 'stressed' | 'unmotivated' | 'pressured';
export type GoalStatus = 'active' | 'completed' | 'paused';

export interface Subtask {
  id: string;
  title: string;
  completed: boolean;
}

export interface Task {
  id: string;
  title: string;
  description?: string;
  priority: Priority;
  status: TaskStatus;
  dueDate?: string;
  subtasks: Subtask[];
  createdAt: string;
  completedAt?: string;
  tags?: string[];
}

export interface Habit {
  id: string;
  title: string;
  icon: string;
  color: string;
  frequency: HabitFrequency;
  customDays?: number[];
  streak: number;
  longestStreak: number;
  completedDates: string[];
  createdAt: string;
  reminderTime?: string;
}

export interface CalendarEvent {
  id: string;
  title: string;
  description?: string;
  startDate: string;
  endDate: string;
  color: string;
  location?: string;
  allDay?: boolean;
}

export interface Note {
  id: string;
  title: string;
  content: string;
  createdAt: string;
  updatedAt: string;
  tags?: string[];
  convertedToTask?: boolean;
}

export interface RoutineItem {
  id: string;
  title: string;
  completed: boolean;
  order: number;
}

export interface Routine {
  id: string;
  title: string;
  type: 'morning' | 'evening' | 'custom';
  items: RoutineItem[];
  isActive: boolean;
  lastCompletedDate?: string;
}

export interface Goal {
  id: string;
  title: string;
  description?: string;
  status: GoalStatus;
  progress: number;
  targetDate?: string;
  createdAt: string;
  linkedTaskIds: string[];
  color: string;
}

export interface SmartAlert {
  id: string;
  type: 'overload' | 'unscheduled' | 'abandoned_habit' | 'empty_day' | 'behind_schedule' | 'great_progress';
  message: string;
  actionLabel?: string;
  priority: 'low' | 'medium' | 'high';
}

export interface DayInsight {
  emotionalState: EmotionalState;
  message: string;
  alerts: SmartAlert[];
  taskCompletionRate: number;
  habitCompletionRate: number;
}
