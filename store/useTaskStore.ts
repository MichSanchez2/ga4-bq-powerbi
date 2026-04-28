import { create } from 'zustand';
import AsyncStorage from '@react-native-async-storage/async-storage';
import type { Task, Subtask, Priority, TaskStatus } from '@/types';
import { MOCK_TASKS } from '@/constants/mockData';

const STORAGE_KEY = 'vyva_tasks';

interface TaskState {
  tasks: Task[];
  loaded: boolean;
  load: () => Promise<void>;
  addTask: (task: Omit<Task, 'id' | 'createdAt' | 'subtasks'>) => Promise<void>;
  updateTask: (id: string, updates: Partial<Task>) => Promise<void>;
  deleteTask: (id: string) => Promise<void>;
  completeTask: (id: string) => Promise<void>;
  toggleSubtask: (taskId: string, subtaskId: string) => Promise<void>;
  addSubtask: (taskId: string, title: string) => Promise<void>;
  deleteSubtask: (taskId: string, subtaskId: string) => Promise<void>;
  getTasksForDate: (date: string) => Task[];
  getPendingTasks: () => Task[];
  getOverdueTasks: () => Task[];
}

const save = async (tasks: Task[]) => {
  await AsyncStorage.setItem(STORAGE_KEY, JSON.stringify(tasks));
};

const uid = () => `t_${Date.now()}_${Math.random().toString(36).slice(2, 7)}`;

export const useTaskStore = create<TaskState>((set, get) => ({
  tasks: [],
  loaded: false,

  load: async () => {
    if (get().loaded) return;
    try {
      const raw = await AsyncStorage.getItem(STORAGE_KEY);
      const tasks = raw ? JSON.parse(raw) : MOCK_TASKS;
      if (!raw) await save(MOCK_TASKS);
      set({ tasks, loaded: true });
    } catch {
      set({ tasks: MOCK_TASKS, loaded: true });
    }
  },

  addTask: async (data) => {
    const task: Task = {
      ...data,
      id: uid(),
      subtasks: [],
      createdAt: new Date().toISOString().split('T')[0],
    };
    const tasks = [...get().tasks, task];
    set({ tasks });
    await save(tasks);
  },

  updateTask: async (id, updates) => {
    const tasks = get().tasks.map((t) => (t.id === id ? { ...t, ...updates } : t));
    set({ tasks });
    await save(tasks);
  },

  deleteTask: async (id) => {
    const tasks = get().tasks.filter((t) => t.id !== id);
    set({ tasks });
    await save(tasks);
  },

  completeTask: async (id) => {
    const tasks = get().tasks.map((t) =>
      t.id === id
        ? { ...t, status: 'completed' as TaskStatus, completedAt: new Date().toISOString().split('T')[0] }
        : t
    );
    set({ tasks });
    await save(tasks);
  },

  toggleSubtask: async (taskId, subtaskId) => {
    const tasks = get().tasks.map((t) => {
      if (t.id !== taskId) return t;
      return {
        ...t,
        subtasks: t.subtasks.map((s) =>
          s.id === subtaskId ? { ...s, completed: !s.completed } : s
        ),
      };
    });
    set({ tasks });
    await save(tasks);
  },

  addSubtask: async (taskId, title) => {
    const subtask: Subtask = { id: uid(), title, completed: false };
    const tasks = get().tasks.map((t) =>
      t.id === taskId ? { ...t, subtasks: [...t.subtasks, subtask] } : t
    );
    set({ tasks });
    await save(tasks);
  },

  deleteSubtask: async (taskId, subtaskId) => {
    const tasks = get().tasks.map((t) =>
      t.id === taskId
        ? { ...t, subtasks: t.subtasks.filter((s) => s.id !== subtaskId) }
        : t
    );
    set({ tasks });
    await save(tasks);
  },

  getTasksForDate: (date) => {
    return get().tasks.filter((t) => t.dueDate === date);
  },

  getPendingTasks: () => {
    return get().tasks.filter((t) => t.status !== 'completed');
  },

  getOverdueTasks: () => {
    const today = new Date().toISOString().split('T')[0];
    return get().tasks.filter(
      (t) => t.status !== 'completed' && t.dueDate && t.dueDate < today
    );
  },
}));
