import React, { useState } from 'react';
import {
  Modal,
  View,
  Text,
  TextInput,
  TouchableOpacity,
  StyleSheet,
  ScrollView,
  Alert,
} from 'react-native';
import { SafeAreaView } from 'react-native-safe-area-context';
import { useTheme } from '@/hooks/useTheme';
import type { Habit, HabitFrequency } from '@/types';
import { HABIT_COLORS } from '@/constants/Colors';

const HABIT_ICONS = ['🧘', '💪', '📚', '💧', '🏃', '🥗', '😴', '🎯', '✍️', '🎵', '🧹', '💊', '🌿', '🧠', '🙏', '📵'];

const FREQ_OPTIONS: { value: HabitFrequency; label: string }[] = [
  { value: 'daily', label: 'Diario' },
  { value: 'weekdays', label: 'Entre semana' },
  { value: 'weekends', label: 'Fines de semana' },
];

interface HabitModalProps {
  visible: boolean;
  habit?: Habit;
  onClose: () => void;
  onSave: (data: Omit<Habit, 'id' | 'streak' | 'longestStreak' | 'completedDates' | 'createdAt'>) => void;
  onDelete?: (id: string) => void;
}

export const HabitModal = ({ visible, habit, onClose, onSave, onDelete }: HabitModalProps) => {
  const { colors } = useTheme();
  const [title, setTitle] = useState(habit?.title ?? '');
  const [icon, setIcon] = useState(habit?.icon ?? '🎯');
  const [color, setColor] = useState(habit?.color ?? HABIT_COLORS[0]);
  const [frequency, setFrequency] = useState<HabitFrequency>(habit?.frequency ?? 'daily');
  const [reminderTime, setReminderTime] = useState(habit?.reminderTime ?? '');

  const handleSave = () => {
    if (!title.trim()) {
      Alert.alert('Nombre requerido', 'Por favor escribe un nombre para el hábito.');
      return;
    }
    onSave({ title: title.trim(), icon, color, frequency, reminderTime: reminderTime || undefined });
    onClose();
  };

  const handleDelete = () => {
    if (!habit || !onDelete) return;
    Alert.alert('Eliminar hábito', '¿Seguro que quieres eliminar este hábito? Se perderá toda la racha.', [
      { text: 'Cancelar', style: 'cancel' },
      { text: 'Eliminar', style: 'destructive', onPress: () => { onDelete(habit.id); onClose(); } },
    ]);
  };

  return (
    <Modal visible={visible} animationType="slide" presentationStyle="pageSheet">
      <SafeAreaView style={[styles.safe, { backgroundColor: colors.background }]} edges={['top', 'bottom']}>
        <View style={[styles.header, { borderBottomColor: colors.border }]}>
          <TouchableOpacity onPress={onClose}>
            <Text style={[styles.cancel, { color: colors.primary }]}>Cancelar</Text>
          </TouchableOpacity>
          <Text style={[styles.headerTitle, { color: colors.text }]}>
            {habit ? 'Editar hábito' : 'Nuevo hábito'}
          </Text>
          <TouchableOpacity onPress={handleSave}>
            <Text style={[styles.save, { color: colors.primary }]}>Guardar</Text>
          </TouchableOpacity>
        </View>

        <ScrollView contentContainerStyle={styles.content}>
          {/* Preview */}
          <View style={styles.preview}>
            <View style={[styles.previewBubble, { backgroundColor: `${color}20` }]}>
              <Text style={styles.previewIcon}>{icon}</Text>
            </View>
            <TextInput
              placeholder="Nombre del hábito"
              placeholderTextColor={colors.textTertiary}
              value={title}
              onChangeText={setTitle}
              style={[styles.titleInput, { color: colors.text }]}
              textAlign="center"
              autoFocus
            />
          </View>

          {/* Icon picker */}
          <View style={styles.section}>
            <Text style={[styles.sectionLabel, { color: colors.textSecondary }]}>Ícono</Text>
            <View style={styles.iconGrid}>
              {HABIT_ICONS.map((ic) => (
                <TouchableOpacity
                  key={ic}
                  onPress={() => setIcon(ic)}
                  style={[
                    styles.iconOption,
                    {
                      backgroundColor: icon === ic ? `${color}20` : colors.borderSubtle,
                      borderColor: icon === ic ? color : 'transparent',
                    },
                  ]}
                >
                  <Text style={styles.iconEmoji}>{ic}</Text>
                </TouchableOpacity>
              ))}
            </View>
          </View>

          {/* Color picker */}
          <View style={styles.section}>
            <Text style={[styles.sectionLabel, { color: colors.textSecondary }]}>Color</Text>
            <View style={styles.colorRow}>
              {HABIT_COLORS.map((c) => (
                <TouchableOpacity
                  key={c}
                  onPress={() => setColor(c)}
                  style={[
                    styles.colorDot,
                    { backgroundColor: c },
                    color === c && styles.colorSelected,
                  ]}
                />
              ))}
            </View>
          </View>

          {/* Frequency */}
          <View style={styles.section}>
            <Text style={[styles.sectionLabel, { color: colors.textSecondary }]}>Frecuencia</Text>
            <View style={styles.freqRow}>
              {FREQ_OPTIONS.map((f) => (
                <TouchableOpacity
                  key={f.value}
                  onPress={() => setFrequency(f.value)}
                  style={[
                    styles.freqChip,
                    {
                      backgroundColor: frequency === f.value ? `${color}20` : colors.borderSubtle,
                      borderColor: frequency === f.value ? color : colors.border,
                    },
                  ]}
                >
                  <Text
                    style={[
                      styles.freqLabel,
                      { color: frequency === f.value ? color : colors.textSecondary },
                    ]}
                  >
                    {f.label}
                  </Text>
                </TouchableOpacity>
              ))}
            </View>
          </View>

          {/* Reminder */}
          <View style={styles.section}>
            <Text style={[styles.sectionLabel, { color: colors.textSecondary }]}>Recordatorio (HH:MM)</Text>
            <View style={[styles.reminderField, { backgroundColor: colors.borderSubtle, borderColor: colors.border }]}>
              <TextInput
                placeholder="09:00"
                placeholderTextColor={colors.textTertiary}
                value={reminderTime}
                onChangeText={setReminderTime}
                style={[styles.reminderInput, { color: colors.text }]}
              />
            </View>
          </View>

          {habit && onDelete && (
            <TouchableOpacity onPress={handleDelete} style={styles.deleteBtn}>
              <Text style={[styles.deleteText, { color: colors.error }]}>Eliminar hábito</Text>
            </TouchableOpacity>
          )}
        </ScrollView>
      </SafeAreaView>
    </Modal>
  );
};

const styles = StyleSheet.create({
  safe: { flex: 1 },
  header: {
    flexDirection: 'row',
    justifyContent: 'space-between',
    alignItems: 'center',
    paddingHorizontal: 20,
    paddingVertical: 14,
    borderBottomWidth: 1,
  },
  headerTitle: { fontSize: 16, fontWeight: '600' },
  cancel: { fontSize: 16 },
  save: { fontSize: 16, fontWeight: '600' },
  content: { padding: 20 },
  preview: { alignItems: 'center', paddingVertical: 24 },
  previewBubble: {
    width: 72,
    height: 72,
    borderRadius: 24,
    alignItems: 'center',
    justifyContent: 'center',
    marginBottom: 12,
  },
  previewIcon: { fontSize: 36 },
  titleInput: { fontSize: 20, fontWeight: '600', textAlign: 'center', minWidth: 200 },
  section: { marginTop: 24 },
  sectionLabel: { fontSize: 11, fontWeight: '600', letterSpacing: 0.6, textTransform: 'uppercase', marginBottom: 12 },
  iconGrid: { flexDirection: 'row', flexWrap: 'wrap', gap: 8 },
  iconOption: { width: 44, height: 44, borderRadius: 12, alignItems: 'center', justifyContent: 'center', borderWidth: 2 },
  iconEmoji: { fontSize: 22 },
  colorRow: { flexDirection: 'row', gap: 10 },
  colorDot: { width: 32, height: 32, borderRadius: 16 },
  colorSelected: { borderWidth: 3, borderColor: '#fff', shadowColor: '#000', shadowOpacity: 0.3, shadowRadius: 4, elevation: 4 },
  freqRow: { flexDirection: 'row', gap: 8, flexWrap: 'wrap' },
  freqChip: { paddingHorizontal: 14, paddingVertical: 8, borderRadius: 10, borderWidth: 1.5 },
  freqLabel: { fontSize: 13, fontWeight: '600' },
  reminderField: { paddingHorizontal: 14, paddingVertical: 12, borderRadius: 12, borderWidth: 1 },
  reminderInput: { fontSize: 15 },
  deleteBtn: { marginTop: 32, alignItems: 'center', paddingVertical: 14 },
  deleteText: { fontSize: 16, fontWeight: '500' },
});
