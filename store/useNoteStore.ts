import { create } from 'zustand';
import AsyncStorage from '@react-native-async-storage/async-storage';
import type { Note } from '@/types';
import { MOCK_NOTES } from '@/constants/mockData';

const STORAGE_KEY = 'vyva_notes';
const uid = () => `n_${Date.now()}_${Math.random().toString(36).slice(2, 7)}`;
const now = () => new Date().toISOString().split('T')[0];

interface NoteState {
  notes: Note[];
  loaded: boolean;
  load: () => Promise<void>;
  addNote: (note: Omit<Note, 'id' | 'createdAt' | 'updatedAt'>) => Promise<Note>;
  updateNote: (id: string, updates: Partial<Note>) => Promise<void>;
  deleteNote: (id: string) => Promise<void>;
  searchNotes: (query: string) => Note[];
}

const save = async (notes: Note[]) => {
  await AsyncStorage.setItem(STORAGE_KEY, JSON.stringify(notes));
};

export const useNoteStore = create<NoteState>((set, get) => ({
  notes: [],
  loaded: false,

  load: async () => {
    if (get().loaded) return;
    try {
      const raw = await AsyncStorage.getItem(STORAGE_KEY);
      const notes = raw ? JSON.parse(raw) : MOCK_NOTES;
      if (!raw) await save(MOCK_NOTES);
      set({ notes, loaded: true });
    } catch {
      set({ notes: MOCK_NOTES, loaded: true });
    }
  },

  addNote: async (data) => {
    const note: Note = { ...data, id: uid(), createdAt: now(), updatedAt: now() };
    const notes = [note, ...get().notes];
    set({ notes });
    await save(notes);
    return note;
  },

  updateNote: async (id, updates) => {
    const notes = get().notes.map((n) =>
      n.id === id ? { ...n, ...updates, updatedAt: now() } : n
    );
    set({ notes });
    await save(notes);
  },

  deleteNote: async (id) => {
    const notes = get().notes.filter((n) => n.id !== id);
    set({ notes });
    await save(notes);
  },

  searchNotes: (query) => {
    const q = query.toLowerCase();
    return get().notes.filter(
      (n) => n.title.toLowerCase().includes(q) || n.content.toLowerCase().includes(q)
    );
  },
}));
