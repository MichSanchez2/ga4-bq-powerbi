import React from 'react';
import { View, Text, TouchableOpacity, StyleSheet, ScrollView } from 'react-native';
import { Ionicons } from '@expo/vector-icons';
import { Card } from '@/components/ui/Card';
import { useTheme } from '@/hooks/useTheme';
import type { Habit } from '@/types';

interface HabitsTodayProps {
  habits: Habit[];
  completedIds: string[];
  onToggle: (id: string) => void;
}

export const HabitsToday = ({ habits, completedIds, onToggle }: HabitsTodayProps) => {
  const { colors } = useTheme();

  if (!habits.length) return null;

  return (
    <Card noPadding>
      <View style={styles.header}>
        <Text style={[styles.sectionLabel, { color: colors.textSecondary }]}>Hábitos de hoy</Text>
        <Text style={[styles.count, { color: colors.textTertiary }]}>
          {completedIds.length}/{habits.length}
        </Text>
      </View>
      <ScrollView
        horizontal
        showsHorizontalScrollIndicator={false}
        contentContainerStyle={styles.list}
      >
        {habits.map((habit) => {
          const done = completedIds.includes(habit.id);
          return (
            <TouchableOpacity
              key={habit.id}
              onPress={() => onToggle(habit.id)}
              style={[
                styles.habitItem,
                {
                  backgroundColor: done ? `${habit.color}20` : colors.borderSubtle,
                  borderColor: done ? habit.color : colors.border,
                },
              ]}
              activeOpacity={0.7}
            >
              <Text style={styles.emoji}>{habit.icon}</Text>
              <Text
                style={[
                  styles.habitTitle,
                  { color: done ? habit.color : colors.textSecondary },
                ]}
                numberOfLines={1}
              >
                {habit.title}
              </Text>
              {done && (
                <Ionicons name="checkmark-circle" size={14} color={habit.color} />
              )}
              {habit.streak > 0 && (
                <View style={styles.streak}>
                  <Text style={styles.streakText}>🔥{habit.streak}</Text>
                </View>
              )}
            </TouchableOpacity>
          );
        })}
      </ScrollView>
    </Card>
  );
};

const styles = StyleSheet.create({
  header: {
    flexDirection: 'row',
    justifyContent: 'space-between',
    alignItems: 'center',
    padding: 16,
    paddingBottom: 8,
  },
  sectionLabel: {
    fontSize: 11,
    fontWeight: '600',
    letterSpacing: 0.8,
    textTransform: 'uppercase',
  },
  count: {
    fontSize: 12,
    fontWeight: '500',
  },
  list: {
    paddingHorizontal: 16,
    paddingBottom: 16,
    gap: 8,
  },
  habitItem: {
    flexDirection: 'row',
    alignItems: 'center',
    gap: 6,
    paddingHorizontal: 12,
    paddingVertical: 8,
    borderRadius: 12,
    borderWidth: 1,
    minWidth: 100,
  },
  emoji: { fontSize: 16 },
  habitTitle: {
    fontSize: 13,
    fontWeight: '500',
    maxWidth: 80,
  },
  streak: { marginLeft: 2 },
  streakText: { fontSize: 11 },
});
