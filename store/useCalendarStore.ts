import { create } from 'zustand';
import AsyncStorage from '@react-native-async-storage/async-storage';
import type { CalendarEvent, CalendarView } from '@/types';
import { MOCK_EVENTS } from '@/constants/mockData';

const STORAGE_KEY = 'vyva_events';
const uid = () => `e_${Date.now()}_${Math.random().toString(36).slice(2, 7)}`;

interface CalendarState {
  events: CalendarEvent[];
  selectedDate: string;
  view: CalendarView;
  loaded: boolean;
  load: () => Promise<void>;
  setSelectedDate: (date: string) => void;
  setView: (view: CalendarView) => void;
  addEvent: (event: Omit<CalendarEvent, 'id'>) => Promise<void>;
  updateEvent: (id: string, updates: Partial<CalendarEvent>) => Promise<void>;
  deleteEvent: (id: string) => Promise<void>;
  getEventsForDate: (date: string) => CalendarEvent[];
  getEventsForDateRange: (start: string, end: string) => CalendarEvent[];
  hasConflict: (startDate: string, endDate: string, excludeId?: string) => boolean;
}

const save = async (events: CalendarEvent[]) => {
  await AsyncStorage.setItem(STORAGE_KEY, JSON.stringify(events));
};

export const useCalendarStore = create<CalendarState>((set, get) => ({
  events: [],
  selectedDate: new Date().toISOString().split('T')[0],
  view: 'week',
  loaded: false,

  load: async () => {
    if (get().loaded) return;
    try {
      const raw = await AsyncStorage.getItem(STORAGE_KEY);
      const events = raw ? JSON.parse(raw) : MOCK_EVENTS;
      if (!raw) await save(MOCK_EVENTS);
      set({ events, loaded: true });
    } catch {
      set({ events: MOCK_EVENTS, loaded: true });
    }
  },

  setSelectedDate: (date) => set({ selectedDate: date }),
  setView: (view) => set({ view }),

  addEvent: async (data) => {
    const event: CalendarEvent = { ...data, id: uid() };
    const events = [...get().events, event];
    set({ events });
    await save(events);
  },

  updateEvent: async (id, updates) => {
    const events = get().events.map((e) => (e.id === id ? { ...e, ...updates } : e));
    set({ events });
    await save(events);
  },

  deleteEvent: async (id) => {
    const events = get().events.filter((e) => e.id !== id);
    set({ events });
    await save(events);
  },

  getEventsForDate: (date) => {
    return get().events.filter((e) => e.startDate.startsWith(date)).sort(
      (a, b) => new Date(a.startDate).getTime() - new Date(b.startDate).getTime()
    );
  },

  getEventsForDateRange: (start, end) => {
    return get().events.filter((e) => {
      const d = e.startDate.split('T')[0];
      return d >= start && d <= end;
    });
  },

  hasConflict: (startDate, endDate, excludeId) => {
    const start = new Date(startDate).getTime();
    const end = new Date(endDate).getTime();
    return get().events.some((e) => {
      if (excludeId && e.id === excludeId) return false;
      const eStart = new Date(e.startDate).getTime();
      const eEnd = new Date(e.endDate).getTime();
      return start < eEnd && end > eStart;
    });
  },
}));
