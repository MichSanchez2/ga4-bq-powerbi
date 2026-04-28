import React, { useEffect, useMemo, useState } from 'react';
import {
  View,
  Text,
  ScrollView,
  TouchableOpacity,
  StyleSheet,
} from 'react-native';
import { SafeAreaView } from 'react-native-safe-area-context';
import { Ionicons } from '@expo/vector-icons';
import { useHabitStore } from '@/store/useHabitStore';
import { useTheme } from '@/hooks/useTheme';
import { HabitModal } from '@/components/habits/HabitModal';
import { ProgressBar } from '@/components/ui/ProgressBar';
import { EmptyState } from '@/components/ui/EmptyState';
import { Button } from '@/components/ui/Button';
import type { Habit } from '@/types';
import { todayStr, addDays } from '@/utils/dateUtils';

const LAST_7_DAYS = Array.from({ length: 7 }, (_, i) => addDays(todayStr(), -(6 - i)));

export default function HabitsScreen() {
  const { colors } = useTheme();
  const { habits, load, addHabit, updateHabit, deleteHabit, toggleHabitToday, isCompletedToday, getHabitsForToday } = useHabitStore();
  const [modalVisible, setModalVisible] = useState(false);
  const [editingHabit, setEditingHabit] = useState<Habit | undefined>();

  useEffect(() => { load(); }, []);

  const todayHabits = useMemo(() => getHabitsForToday(), [habits]);
  const allHabits = habits;
  const today = todayStr();
  const completedToday = todayHabits.filter((h) => h.completedDates.includes(today));
  const completionRate = todayHabits.length > 0 ? Math.round((completedToday.length / todayHabits.length) * 100) : 0;

  const openCreate = () => { setEditingHabit(undefined); setModalVisible(true); };
  const openEdit = (habit: Habit) => { setEditingHabit(habit); setModalVisible(true); };

  return (
    <SafeAreaView style={[styles.safe, { backgroundColor: colors.background }]} edges={['top']}>
      {/* Header */}
      <View style={[styles.header, { borderBottomColor: colors.border }]}>
        <View>
          <Text style={[styles.title, { color: colors.text }]}>Hábitos</Text>
          <Text style={[styles.subtitle, { color: colors.textSecondary }]}>
            {completedToday.length}/{todayHabits.length} completados hoy
          </Text>
        </View>
        <TouchableOpacity
          onPress={openCreate}
          style={[styles.addBtn, { backgroundColor: colors.primary }]}
        >
          <Ionicons name="add" size={22} color="#fff" />
        </TouchableOpacity>
      </View>

      <ScrollView showsVerticalScrollIndicator={false}>
        {/* Today's progress card */}
        {todayHabits.length > 0 && (
          <View style={[styles.progressCard, { backgroundColor: colors.surface, borderColor: colors.border }]}>
            <View style={styles.progressHeader}>
              <Text style={[styles.progressTitle, { color: colors.text }]}>Progreso de hoy</Text>
              <Text style={[styles.progressPercent, { color: colors.primary }]}>{completionRate}%</Text>
            </View>
            <ProgressBar progress={completionRate} color={colors.primary} height={8} />
            <Text style={[styles.progressSub, { color: colors.textSecondary }]}>
              {completedToday.length === todayHabits.length
                ? '¡Completaste todos los hábitos de hoy! 🎉'
                : `${todayHabits.length - completedToday.length} hábito${todayHabits.length - completedToday.length !== 1 ? 's' : ''} pendiente${todayHabits.length - completedToday.length !== 1 ? 's' : ''}`}
            </Text>
          </View>
        )}

        {/* Habit list */}
        <View style={styles.section}>
          <Text style={[styles.sectionLabel, { color: colors.textSecondary }]}>
            {todayHabits.length > 0 ? 'Hábitos de hoy' : 'Todos los hábitos'}
          </Text>
          {allHabits.length === 0 ? (
            <EmptyState
              emoji="🌱"
              title="Sin hábitos todavía"
              subtitle="Crea tu primer hábito y comienza a construir rutinas positivas"
              action={<Button label="Crear hábito" onPress={openCreate} size="sm" />}
            />
          ) : (
            allHabits.map((habit) => {
              const done = isCompletedToday(habit.id);
              return (
                <TouchableOpacity
                  key={habit.id}
                  style={[
                    styles.habitCard,
                    {
                      backgroundColor: colors.surface,
                      borderColor: done ? habit.color : colors.border,
                      borderLeftColor: habit.color,
                    },
                  ]}
                  onPress={() => openEdit(habit)}
                  activeOpacity={0.7}
                >
                  <TouchableOpacity
                    onPress={() => toggleHabitToday(habit.id)}
                    style={[
                      styles.habitCheck,
                      {
                        backgroundColor: done ? `${habit.color}20` : colors.borderSubtle,
                        borderColor: done ? habit.color : colors.border,
                      },
                    ]}
                    hitSlop={{ top: 8, bottom: 8, left: 8, right: 8 }}
                  >
                    {done ? (
                      <Text style={styles.habitIcon}>{habit.icon}</Text>
                    ) : (
                      <Text style={[styles.habitIconDim]}>{habit.icon}</Text>
                    )}
                  </TouchableOpacity>

                  <View style={styles.habitContent}>
                    <Text style={[styles.habitTitle, { color: done ? colors.textSecondary : colors.text }]}>
                      {habit.title}
                    </Text>
                    <View style={styles.habitMeta}>
                      {habit.streak > 0 && (
                        <View style={styles.streakBadge}>
                          <Text style={styles.streakText}>🔥 {habit.streak} días</Text>
                        </View>
                      )}
                      <Text style={[styles.habitFreq, { color: colors.textTertiary }]}>
                        {habit.frequency === 'daily' ? 'Diario' : habit.frequency === 'weekdays' ? 'Entre semana' : 'Fines de semana'}
                      </Text>
                    </View>
                  </View>

                  {/* 7-day history */}
                  <View style={styles.weekHistory}>
                    {LAST_7_DAYS.map((d) => {
                      const completed = habit.completedDates.includes(d);
                      const isToday = d === today;
                      return (
                        <View
                          key={d}
                          style={[
                            styles.historyDot,
                            {
                              backgroundColor: completed
                                ? habit.color
                                : isToday ? `${habit.color}30` : colors.borderSubtle,
                              borderWidth: isToday ? 1 : 0,
                              borderColor: habit.color,
                            },
                          ]}
                        />
                      );
                    })}
                  </View>
                </TouchableOpacity>
              );
            })
          )}
        </View>

        <View style={{ height: 80 }} />
      </ScrollView>

      <HabitModal
        visible={modalVisible}
        habit={editingHabit}
        onClose={() => setModalVisible(false)}
        onSave={(data) => {
          if (editingHabit) updateHabit(editingHabit.id, data);
          else addHabit(data);
        }}
        onDelete={deleteHabit}
      />
    </SafeAreaView>
  );
}

const styles = StyleSheet.create({
  safe: { flex: 1 },
  header: {
    flexDirection: 'row',
    justifyContent: 'space-between',
    alignItems: 'flex-start',
    paddingHorizontal: 20,
    paddingTop: 8,
    paddingBottom: 12,
    borderBottomWidth: 1,
  },
  title: { fontSize: 28, fontWeight: '700', letterSpacing: -0.5 },
  subtitle: { fontSize: 13, marginTop: 2 },
  addBtn: {
    width: 36, height: 36, borderRadius: 12,
    alignItems: 'center', justifyContent: 'center', marginTop: 4,
  },
  progressCard: {
    margin: 16,
    padding: 16,
    borderRadius: 16,
    borderWidth: 1,
    gap: 10,
  },
  progressHeader: { flexDirection: 'row', justifyContent: 'space-between', alignItems: 'center' },
  progressTitle: { fontSize: 15, fontWeight: '600' },
  progressPercent: { fontSize: 22, fontWeight: '700' },
  progressSub: { fontSize: 13 },
  section: { paddingHorizontal: 16, gap: 8 },
  sectionLabel: {
    fontSize: 11, fontWeight: '600', letterSpacing: 0.8,
    textTransform: 'uppercase', marginBottom: 4,
  },
  habitCard: {
    flexDirection: 'row',
    alignItems: 'center',
    gap: 12,
    padding: 14,
    borderRadius: 14,
    borderWidth: 1,
    borderLeftWidth: 3,
  },
  habitCheck: {
    width: 44,
    height: 44,
    borderRadius: 14,
    alignItems: 'center',
    justifyContent: 'center',
    borderWidth: 1.5,
    flexShrink: 0,
  },
  habitIcon: { fontSize: 22 },
  habitIconDim: { fontSize: 22, opacity: 0.5 },
  habitContent: { flex: 1 },
  habitTitle: { fontSize: 14, fontWeight: '600', marginBottom: 4 },
  habitMeta: { flexDirection: 'row', alignItems: 'center', gap: 8 },
  streakBadge: {
    paddingHorizontal: 8,
    paddingVertical: 2,
    borderRadius: 8,
    backgroundColor: '#FFF3E0',
  },
  streakText: { fontSize: 11, fontWeight: '600', color: '#F59E0B' },
  habitFreq: { fontSize: 11 },
  weekHistory: { flexDirection: 'row', gap: 3 },
  historyDot: { width: 7, height: 7, borderRadius: 3.5 },
});
