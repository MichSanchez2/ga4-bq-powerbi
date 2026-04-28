import { create } from 'zustand';
import AsyncStorage from '@react-native-async-storage/async-storage';
import type { Goal, GoalStatus } from '@/types';
import { MOCK_GOALS } from '@/constants/mockData';

const STORAGE_KEY = 'vyva_goals';
const uid = () => `g_${Date.now()}_${Math.random().toString(36).slice(2, 7)}`;

interface GoalState {
  goals: Goal[];
  loaded: boolean;
  load: () => Promise<void>;
  addGoal: (goal: Omit<Goal, 'id' | 'createdAt'>) => Promise<void>;
  updateGoal: (id: string, updates: Partial<Goal>) => Promise<void>;
  deleteGoal: (id: string) => Promise<void>;
  updateProgress: (id: string, progress: number) => Promise<void>;
  linkTask: (goalId: string, taskId: string) => Promise<void>;
  unlinkTask: (goalId: string, taskId: string) => Promise<void>;
}

const save = async (goals: Goal[]) => {
  await AsyncStorage.setItem(STORAGE_KEY, JSON.stringify(goals));
};

export const useGoalStore = create<GoalState>((set, get) => ({
  goals: [],
  loaded: false,

  load: async () => {
    if (get().loaded) return;
    try {
      const raw = await AsyncStorage.getItem(STORAGE_KEY);
      const goals = raw ? JSON.parse(raw) : MOCK_GOALS;
      if (!raw) await save(MOCK_GOALS);
      set({ goals, loaded: true });
    } catch {
      set({ goals: MOCK_GOALS, loaded: true });
    }
  },

  addGoal: async (data) => {
    const goal: Goal = {
      ...data,
      id: uid(),
      createdAt: new Date().toISOString().split('T')[0],
    };
    const goals = [...get().goals, goal];
    set({ goals });
    await save(goals);
  },

  updateGoal: async (id, updates) => {
    const goals = get().goals.map((g) => (g.id === id ? { ...g, ...updates } : g));
    set({ goals });
    await save(goals);
  },

  deleteGoal: async (id) => {
    const goals = get().goals.filter((g) => g.id !== id);
    set({ goals });
    await save(goals);
  },

  updateProgress: async (id, progress) => {
    const clamped = Math.max(0, Math.min(100, progress));
    const updates: Partial<Goal> = { progress: clamped };
    if (clamped === 100) updates.status = 'completed';
    const goals = get().goals.map((g) => (g.id === id ? { ...g, ...updates } : g));
    set({ goals });
    await save(goals);
  },

  linkTask: async (goalId, taskId) => {
    const goals = get().goals.map((g) =>
      g.id === goalId && !g.linkedTaskIds.includes(taskId)
        ? { ...g, linkedTaskIds: [...g.linkedTaskIds, taskId] }
        : g
    );
    set({ goals });
    await save(goals);
  },

  unlinkTask: async (goalId, taskId) => {
    const goals = get().goals.map((g) =>
      g.id === goalId
        ? { ...g, linkedTaskIds: g.linkedTaskIds.filter((id) => id !== taskId) }
        : g
    );
    set({ goals });
    await save(goals);
  },
}));
