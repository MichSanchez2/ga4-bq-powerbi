import React, { useState } from 'react';
import { View, Text, TouchableOpacity, StyleSheet } from 'react-native';
import { Ionicons } from '@expo/vector-icons';
import { useTheme } from '@/hooks/useTheme';
import { Badge } from '@/components/ui/Badge';
import { PRIORITY_COLORS } from '@/constants/Colors';
import { formatRelativeDate } from '@/utils/dateUtils';
import type { Task } from '@/types';

const PRIORITY_LABEL: Record<string, string> = {
  high: 'Alta', medium: 'Media', low: 'Baja',
};

interface TaskItemProps {
  task: Task;
  onComplete: () => void;
  onPress: () => void;
}

export const TaskItem = ({ task, onComplete, onPress }: TaskItemProps) => {
  const { colors, isDark } = useTheme();
  const pc = PRIORITY_COLORS[isDark ? 'dark' : 'light'][task.priority];
  const isCompleted = task.status === 'completed';
  const subtasksDone = task.subtasks.filter((s) => s.completed).length;

  return (
    <TouchableOpacity
      onPress={onPress}
      style={[styles.container, { backgroundColor: colors.surface, borderColor: colors.border }]}
      activeOpacity={0.7}
    >
      <TouchableOpacity
        onPress={onComplete}
        style={[
          styles.checkbox,
          {
            borderColor: isCompleted ? colors.success : colors.border,
            backgroundColor: isCompleted ? `${colors.success}15` : 'transparent',
          },
        ]}
        hitSlop={{ top: 8, bottom: 8, left: 8, right: 8 }}
      >
        {isCompleted && <Ionicons name="checkmark" size={13} color={colors.success} />}
      </TouchableOpacity>

      <View style={styles.content}>
        <Text
          style={[
            styles.title,
            { color: isCompleted ? colors.textTertiary : colors.text },
            isCompleted && styles.strikethrough,
          ]}
          numberOfLines={2}
        >
          {task.title}
        </Text>

        <View style={styles.meta}>
          <Badge
            label={PRIORITY_LABEL[task.priority]}
            color={pc.dot}
            bg={pc.bg}
            size="sm"
          />
          {task.dueDate && (
            <View style={styles.dateRow}>
              <Ionicons name="calendar-outline" size={11} color={colors.textTertiary} />
              <Text style={[styles.date, { color: colors.textSecondary }]}>
                {formatRelativeDate(task.dueDate)}
              </Text>
            </View>
          )}
          {task.subtasks.length > 0 && (
            <Text style={[styles.subtaskCount, { color: colors.textTertiary }]}>
              {subtasksDone}/{task.subtasks.length}
            </Text>
          )}
        </View>
      </View>

      <Ionicons name="chevron-forward" size={16} color={colors.textTertiary} />
    </TouchableOpacity>
  );
};

const styles = StyleSheet.create({
  container: {
    flexDirection: 'row',
    alignItems: 'center',
    gap: 12,
    padding: 14,
    borderRadius: 14,
    borderWidth: 1,
  },
  checkbox: {
    width: 22,
    height: 22,
    borderRadius: 6,
    borderWidth: 1.5,
    alignItems: 'center',
    justifyContent: 'center',
    flexShrink: 0,
  },
  content: { flex: 1 },
  title: {
    fontSize: 14,
    fontWeight: '500',
    lineHeight: 20,
    marginBottom: 5,
  },
  strikethrough: { textDecorationLine: 'line-through' },
  meta: { flexDirection: 'row', alignItems: 'center', gap: 8, flexWrap: 'wrap' },
  dateRow: { flexDirection: 'row', alignItems: 'center', gap: 3 },
  date: { fontSize: 11 },
  subtaskCount: { fontSize: 11 },
});
