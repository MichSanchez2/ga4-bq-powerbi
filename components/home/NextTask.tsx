import React from 'react';
import { View, Text, TouchableOpacity, StyleSheet } from 'react-native';
import { Ionicons } from '@expo/vector-icons';
import { Card } from '@/components/ui/Card';
import { Badge } from '@/components/ui/Badge';
import { useTheme } from '@/hooks/useTheme';
import { PRIORITY_COLORS } from '@/constants/Colors';
import { formatRelativeDate } from '@/utils/dateUtils';
import type { Task } from '@/types';

const PRIORITY_LABEL: Record<string, string> = {
  high: 'Alta', medium: 'Media', low: 'Baja',
};

interface NextTaskProps {
  task: Task;
  onComplete: () => void;
  onPress: () => void;
}

export const NextTask = ({ task, onComplete, onPress }: NextTaskProps) => {
  const { colors, isDark } = useTheme();
  const pc = PRIORITY_COLORS[isDark ? 'dark' : 'light'][task.priority];

  return (
    <Card>
      <Text style={[styles.sectionLabel, { color: colors.textSecondary }]}>Próxima tarea</Text>
      <TouchableOpacity onPress={onPress} activeOpacity={0.7}>
        <View style={styles.row}>
          <TouchableOpacity
            onPress={onComplete}
            style={[styles.checkbox, { borderColor: colors.border }]}
            hitSlop={{ top: 8, bottom: 8, left: 8, right: 8 }}
          >
            {task.status === 'completed' && (
              <Ionicons name="checkmark" size={14} color={colors.primary} />
            )}
          </TouchableOpacity>
          <View style={styles.content}>
            <Text
              style={[
                styles.title,
                { color: colors.text },
                task.status === 'completed' && styles.strikethrough,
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
                <Text style={[styles.date, { color: colors.textSecondary }]}>
                  {formatRelativeDate(task.dueDate)}
                </Text>
              )}
            </View>
          </View>
          <Ionicons name="chevron-forward" size={16} color={colors.textTertiary} />
        </View>
      </TouchableOpacity>
    </Card>
  );
};

const styles = StyleSheet.create({
  sectionLabel: {
    fontSize: 11,
    fontWeight: '600',
    letterSpacing: 0.8,
    textTransform: 'uppercase',
    marginBottom: 12,
  },
  row: {
    flexDirection: 'row',
    alignItems: 'center',
    gap: 12,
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
    fontSize: 15,
    fontWeight: '500',
    lineHeight: 20,
    marginBottom: 6,
  },
  strikethrough: {
    textDecorationLine: 'line-through',
    opacity: 0.5,
  },
  meta: {
    flexDirection: 'row',
    alignItems: 'center',
    gap: 8,
  },
  date: {
    fontSize: 12,
  },
});
