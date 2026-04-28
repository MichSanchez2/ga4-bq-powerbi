import React, { useEffect, useState } from 'react';
import {
  View,
  Text,
  ScrollView,
  TouchableOpacity,
  StyleSheet,
  Modal,
  TextInput,
  Alert,
} from 'react-native';
import { SafeAreaView } from 'react-native-safe-area-context';
import { Ionicons } from '@expo/vector-icons';
import { useNoteStore } from '@/store/useNoteStore';
import { useRoutineStore } from '@/store/useRoutineStore';
import { useGoalStore } from '@/store/useGoalStore';
import { useTaskStore } from '@/store/useTaskStore';
import { useHabitStore } from '@/store/useHabitStore';
import { useTheme } from '@/hooks/useTheme';
import { useEmotionalEngine } from '@/hooks/useEmotionalEngine';
import { Card } from '@/components/ui/Card';
import { ProgressBar } from '@/components/ui/ProgressBar';
import { EmptyState } from '@/components/ui/EmptyState';
import { SmartAlerts } from '@/components/home/SmartAlerts';
import { formatRelativeDate } from '@/utils/dateUtils';
import type { Note, Routine, Goal } from '@/types';

type Section = 'menu' | 'notes' | 'routines' | 'goals' | 'insights' | 'settings';

export default function MoreScreen() {
  const { colors, isDark, setColorScheme } = useTheme();
  const [section, setSection] = useState<Section>('menu');

  const { notes, load: loadNotes, addNote, updateNote, deleteNote } = useNoteStore();
  const { routines, load: loadRoutines, toggleRoutineItem, resetRoutine, completeRoutine, getCompletionRate } = useRoutineStore();
  const { goals, load: loadGoals, addGoal, updateGoal, updateProgress, deleteGoal } = useGoalStore();
  const { tasks, load: loadTasks } = useTaskStore();
  const { habits, load: loadHabits } = useHabitStore();
  const { insight } = useEmotionalEngine();

  useEffect(() => {
    loadNotes();
    loadRoutines();
    loadGoals();
    loadTasks();
    loadHabits();
  }, []);

  const MENU_ITEMS = [
    { id: 'notes' as Section, icon: 'document-text-outline', label: 'Notas', count: notes.length, color: '#6366F1' },
    { id: 'routines' as Section, icon: 'repeat-outline', label: 'Rutinas', count: routines.length, color: '#0EA5E9' },
    { id: 'goals' as Section, icon: 'flag-outline', label: 'Metas', count: goals.filter((g) => g.status === 'active').length, color: '#10B981' },
    { id: 'insights' as Section, icon: 'bulb-outline', label: 'Insights', count: insight.alerts.length, color: '#F59E0B' },
    { id: 'settings' as Section, icon: 'settings-outline', label: 'Ajustes', color: colors.textSecondary },
  ];

  if (section !== 'menu') {
    return (
      <SafeAreaView style={[styles.safe, { backgroundColor: colors.background }]} edges={['top']}>
        <View style={[styles.subHeader, { borderBottomColor: colors.border }]}>
          <TouchableOpacity onPress={() => setSection('menu')} style={styles.backBtn}>
            <Ionicons name="arrow-back" size={22} color={colors.primary} />
          </TouchableOpacity>
          <Text style={[styles.subTitle, { color: colors.text }]}>
            {section === 'notes' ? 'Notas'
              : section === 'routines' ? 'Rutinas'
              : section === 'goals' ? 'Metas'
              : section === 'insights' ? 'Insights'
              : 'Ajustes'}
          </Text>
          <View style={{ width: 40 }} />
        </View>

        {section === 'notes' && <NotesView notes={notes} addNote={addNote} updateNote={updateNote} deleteNote={deleteNote} />}
        {section === 'routines' && <RoutinesView routines={routines} onToggle={toggleRoutineItem} onReset={resetRoutine} onComplete={completeRoutine} getRate={getCompletionRate} />}
        {section === 'goals' && <GoalsView goals={goals} addGoal={addGoal} updateProgress={updateProgress} deleteGoal={deleteGoal} />}
        {section === 'insights' && <InsightsView insight={insight} tasks={tasks} habits={habits} />}
        {section === 'settings' && <SettingsView isDark={isDark} onToggleTheme={() => setColorScheme(isDark ? 'light' : 'dark')} />}
      </SafeAreaView>
    );
  }

  return (
    <SafeAreaView style={[styles.safe, { backgroundColor: colors.background }]} edges={['top']}>
      <View style={styles.menuHeader}>
        <Text style={[styles.menuTitle, { color: colors.text }]}>Más</Text>
      </View>
      <ScrollView contentContainerStyle={styles.menuList}>
        {MENU_ITEMS.map((item) => (
          <TouchableOpacity
            key={item.id}
            onPress={() => setSection(item.id)}
            style={[styles.menuItem, { backgroundColor: colors.surface, borderColor: colors.border }]}
            activeOpacity={0.7}
          >
            <View style={[styles.menuIcon, { backgroundColor: `${item.color}20` }]}>
              <Ionicons name={item.icon as any} size={20} color={item.color} />
            </View>
            <Text style={[styles.menuLabel, { color: colors.text }]}>{item.label}</Text>
            <View style={styles.menuRight}>
              {item.count !== undefined && item.count > 0 && (
                <View style={[styles.countBadge, { backgroundColor: colors.borderSubtle }]}>
                  <Text style={[styles.countText, { color: colors.textSecondary }]}>{item.count}</Text>
                </View>
              )}
              <Ionicons name="chevron-forward" size={16} color={colors.textTertiary} />
            </View>
          </TouchableOpacity>
        ))}
        <View style={{ height: 60 }} />
      </ScrollView>
    </SafeAreaView>
  );
}

// ─── Notes View ───────────────────────────────────────────────────────────────
function NotesView({ notes, addNote, updateNote, deleteNote }: any) {
  const { colors } = useTheme();
  const [noteModal, setNoteModal] = useState(false);
  const [editing, setEditing] = useState<Note | undefined>();
  const [noteTitle, setNoteTitle] = useState('');
  const [noteContent, setNoteContent] = useState('');

  const openCreate = () => { setEditing(undefined); setNoteTitle(''); setNoteContent(''); setNoteModal(true); };
  const openEdit = (n: Note) => { setEditing(n); setNoteTitle(n.title); setNoteContent(n.content); setNoteModal(true); };

  const handleSave = async () => {
    if (!noteTitle.trim()) return;
    if (editing) {
      await updateNote(editing.id, { title: noteTitle, content: noteContent });
    } else {
      await addNote({ title: noteTitle, content: noteContent });
    }
    setNoteModal(false);
  };

  const handleDelete = (id: string) => {
    Alert.alert('Eliminar nota', '¿Seguro?', [
      { text: 'Cancelar', style: 'cancel' },
      { text: 'Eliminar', style: 'destructive', onPress: () => deleteNote(id) },
    ]);
  };

  return (
    <View style={{ flex: 1 }}>
      <TouchableOpacity
        onPress={openCreate}
        style={[styles.floatingAdd, { backgroundColor: colors.primary }]}
      >
        <Ionicons name="add" size={24} color="#fff" />
      </TouchableOpacity>
      <ScrollView contentContainerStyle={styles.sectionContent}>
        {notes.length === 0 ? (
          <EmptyState emoji="📝" title="Sin notas" subtitle="Tus notas rápidas aparecerán aquí" />
        ) : (
          notes.map((note: Note) => (
            <TouchableOpacity
              key={note.id}
              onPress={() => openEdit(note)}
              style={[styles.noteCard, { backgroundColor: colors.surface, borderColor: colors.border }]}
            >
              <View style={styles.noteCardHeader}>
                <Text style={[styles.noteTitle, { color: colors.text }]} numberOfLines={1}>{note.title}</Text>
                <TouchableOpacity onPress={() => handleDelete(note.id)} hitSlop={{ top: 8, bottom: 8, left: 8, right: 8 }}>
                  <Ionicons name="trash-outline" size={16} color={colors.textTertiary} />
                </TouchableOpacity>
              </View>
              <Text style={[styles.notePreview, { color: colors.textSecondary }]} numberOfLines={3}>{note.content}</Text>
              <Text style={[styles.noteDate, { color: colors.textTertiary }]}>{formatRelativeDate(note.updatedAt)}</Text>
            </TouchableOpacity>
          ))
        )}
        <View style={{ height: 80 }} />
      </ScrollView>
      <Modal visible={noteModal} animationType="slide" presentationStyle="pageSheet">
        <SafeAreaView style={[styles.safe, { backgroundColor: colors.background }]} edges={['top', 'bottom']}>
          <View style={[styles.subHeader, { borderBottomColor: colors.border }]}>
            <TouchableOpacity onPress={() => setNoteModal(false)}>
              <Text style={[styles.cancel, { color: colors.primary }]}>Cancelar</Text>
            </TouchableOpacity>
            <Text style={[styles.subTitle, { color: colors.text }]}>{editing ? 'Editar' : 'Nueva nota'}</Text>
            <TouchableOpacity onPress={handleSave}>
              <Text style={[styles.save, { color: colors.primary }]}>Guardar</Text>
            </TouchableOpacity>
          </View>
          <ScrollView contentContainerStyle={{ padding: 20, gap: 12 }}>
            <TextInput
              placeholder="Título"
              placeholderTextColor={colors.textTertiary}
              value={noteTitle}
              onChangeText={setNoteTitle}
              style={[styles.noteInputTitle, { color: colors.text, borderBottomColor: colors.border }]}
              autoFocus
            />
            <TextInput
              placeholder="Escribe tu nota..."
              placeholderTextColor={colors.textTertiary}
              value={noteContent}
              onChangeText={setNoteContent}
              multiline
              style={[styles.noteInputContent, { color: colors.text }]}
            />
          </ScrollView>
        </SafeAreaView>
      </Modal>
    </View>
  );
}

// ─── Routines View ────────────────────────────────────────────────────────────
function RoutinesView({ routines, onToggle, onReset, onComplete, getRate }: any) {
  const { colors } = useTheme();
  return (
    <ScrollView contentContainerStyle={styles.sectionContent}>
      {routines.map((routine: Routine) => {
        const rate = getRate(routine.id);
        return (
          <View key={routine.id} style={[styles.routineCard, { backgroundColor: colors.surface, borderColor: colors.border }]}>
            <View style={styles.routineHeader}>
              <View>
                <Text style={[styles.routineTitle, { color: colors.text }]}>{routine.title}</Text>
                <Text style={[styles.routineType, { color: colors.textSecondary }]}>
                  {routine.type === 'morning' ? '☀️ Mañana' : routine.type === 'evening' ? '🌙 Noche' : '⚡ Personalizada'}
                </Text>
              </View>
              <Text style={[styles.routineRate, { color: colors.primary }]}>{rate}%</Text>
            </View>
            <ProgressBar progress={rate} height={5} style={{ marginVertical: 10 }} />
            {routine.items.map((item: any) => (
              <TouchableOpacity
                key={item.id}
                onPress={() => onToggle(routine.id, item.id)}
                style={styles.routineItem}
              >
                <View style={[
                  styles.routineCheck,
                  { borderColor: item.completed ? colors.success : colors.border, backgroundColor: item.completed ? `${colors.success}15` : 'transparent' }
                ]}>
                  {item.completed && <Ionicons name="checkmark" size={12} color={colors.success} />}
                </View>
                <Text style={[
                  styles.routineItemText,
                  { color: item.completed ? colors.textSecondary : colors.text },
                  item.completed && { textDecorationLine: 'line-through' },
                ]}>
                  {item.title}
                </Text>
              </TouchableOpacity>
            ))}
            <View style={styles.routineActions}>
              <TouchableOpacity onPress={() => onReset(routine.id)} style={[styles.routineBtn, { borderColor: colors.border }]}>
                <Text style={[styles.routineBtnText, { color: colors.textSecondary }]}>Reiniciar</Text>
              </TouchableOpacity>
              <TouchableOpacity onPress={() => onComplete(routine.id)} style={[styles.routineBtn, { backgroundColor: colors.primary }]}>
                <Text style={[styles.routineBtnText, { color: '#fff' }]}>Completar todo</Text>
              </TouchableOpacity>
            </View>
          </View>
        );
      })}
      <View style={{ height: 80 }} />
    </ScrollView>
  );
}

// ─── Goals View ───────────────────────────────────────────────────────────────
function GoalsView({ goals, addGoal, updateProgress, deleteGoal }: any) {
  const { colors } = useTheme();
  const [modalVisible, setModalVisible] = useState(false);
  const [title, setTitle] = useState('');
  const [description, setDescription] = useState('');

  const handleAdd = async () => {
    if (!title.trim()) return;
    await addGoal({
      title: title.trim(),
      description,
      status: 'active',
      progress: 0,
      linkedTaskIds: [],
      color: '#8B5CF6',
    });
    setTitle('');
    setDescription('');
    setModalVisible(false);
  };

  return (
    <View style={{ flex: 1 }}>
      <TouchableOpacity
        onPress={() => setModalVisible(true)}
        style={[styles.floatingAdd, { backgroundColor: colors.primary }]}
      >
        <Ionicons name="add" size={24} color="#fff" />
      </TouchableOpacity>
      <ScrollView contentContainerStyle={styles.sectionContent}>
        {goals.length === 0 ? (
          <EmptyState emoji="🎯" title="Sin metas" subtitle="Define tus objetivos y sigue tu progreso" />
        ) : (
          goals.map((goal: Goal) => (
            <View key={goal.id} style={[styles.goalCard, { backgroundColor: colors.surface, borderColor: colors.border, borderLeftColor: goal.color }]}>
              <View style={styles.goalHeader}>
                <Text style={[styles.goalTitle, { color: colors.text }]}>{goal.title}</Text>
                <TouchableOpacity onPress={() => {
                  Alert.alert('Actualizar progreso', 'Nuevo porcentaje (0-100):', [
                    { text: 'Cancelar', style: 'cancel' },
                    {
                      text: 'OK',
                      onPress: () => {
                        Alert.prompt?.('Progreso', '', (val) => {
                          const n = parseInt(val, 10);
                          if (!isNaN(n)) updateProgress(goal.id, n);
                        });
                      },
                    },
                  ]);
                }}>
                  <Text style={[styles.goalProgress, { color: goal.color }]}>{goal.progress}%</Text>
                </TouchableOpacity>
              </View>
              {goal.description && (
                <Text style={[styles.goalDesc, { color: colors.textSecondary }]}>{goal.description}</Text>
              )}
              <ProgressBar progress={goal.progress} color={goal.color} height={6} style={{ marginTop: 10 }} />
              {goal.targetDate && (
                <Text style={[styles.goalDate, { color: colors.textTertiary }]}>
                  Meta: {formatRelativeDate(goal.targetDate)}
                </Text>
              )}
            </View>
          ))
        )}
        <View style={{ height: 80 }} />
      </ScrollView>
      <Modal visible={modalVisible} animationType="slide" presentationStyle="pageSheet">
        <SafeAreaView style={[styles.safe, { backgroundColor: colors.background }]} edges={['top', 'bottom']}>
          <View style={[styles.subHeader, { borderBottomColor: colors.border }]}>
            <TouchableOpacity onPress={() => setModalVisible(false)}>
              <Text style={[styles.cancel, { color: colors.primary }]}>Cancelar</Text>
            </TouchableOpacity>
            <Text style={[styles.subTitle, { color: colors.text }]}>Nueva meta</Text>
            <TouchableOpacity onPress={handleAdd}>
              <Text style={[styles.save, { color: colors.primary }]}>Guardar</Text>
            </TouchableOpacity>
          </View>
          <View style={{ padding: 20, gap: 16 }}>
            <TextInput
              placeholder="¿Cuál es tu meta?"
              placeholderTextColor={colors.textTertiary}
              value={title}
              onChangeText={setTitle}
              style={[styles.noteInputTitle, { color: colors.text, borderBottomColor: colors.border }]}
              autoFocus
            />
            <TextInput
              placeholder="Descripción (opcional)"
              placeholderTextColor={colors.textTertiary}
              value={description}
              onChangeText={setDescription}
              style={[{ color: colors.text, fontSize: 15, borderBottomWidth: 1, borderBottomColor: colors.border, paddingVertical: 12 }]}
            />
          </View>
        </SafeAreaView>
      </Modal>
    </View>
  );
}

// ─── Insights View ────────────────────────────────────────────────────────────
function InsightsView({ insight, tasks, habits }: any) {
  const { colors } = useTheme();
  const pendingTasks = tasks.filter((t: any) => t.status !== 'completed').length;
  const today = new Date().toISOString().split('T')[0];
  const completedToday = tasks.filter((t: any) => t.completedAt === today).length;
  const longestStreak = Math.max(...habits.map((h: any) => h.longestStreak), 0);
  const totalStreak = habits.reduce((acc: number, h: any) => acc + h.streak, 0);

  return (
    <ScrollView contentContainerStyle={styles.sectionContent}>
      {/* Emotional state card */}
      <Card>
        <Text style={[styles.insightCardTitle, { color: colors.textSecondary }]}>Estado de hoy</Text>
        <Text style={[styles.insightMessage, { color: colors.text }]}>{insight.message}</Text>
        <View style={styles.insightStats}>
          <View style={styles.insightStat}>
            <Text style={[styles.insightStatNum, { color: colors.primary }]}>{insight.taskCompletionRate}%</Text>
            <Text style={[styles.insightStatLabel, { color: colors.textSecondary }]}>Tareas</Text>
          </View>
          <View style={styles.insightDivider} />
          <View style={styles.insightStat}>
            <Text style={[styles.insightStatNum, { color: colors.success }]}>{insight.habitCompletionRate}%</Text>
            <Text style={[styles.insightStatLabel, { color: colors.textSecondary }]}>Hábitos</Text>
          </View>
          <View style={styles.insightDivider} />
          <View style={styles.insightStat}>
            <Text style={[styles.insightStatNum, { color: colors.warning }]}>{completedToday}</Text>
            <Text style={[styles.insightStatLabel, { color: colors.textSecondary }]}>Completadas hoy</Text>
          </View>
        </View>
      </Card>

      {/* Stats */}
      <Card style={{ marginTop: 12 }}>
        <Text style={[styles.insightCardTitle, { color: colors.textSecondary }]}>Estadísticas</Text>
        <View style={styles.statsGrid}>
          {[
            { label: 'Pendientes', value: pendingTasks, icon: '📋', color: colors.warning },
            { label: 'Racha máxima', value: `${longestStreak}d`, icon: '🔥', color: '#F59E0B' },
            { label: 'Total hábitos', value: habits.length, icon: '💪', color: colors.success },
            { label: 'Racha activa', value: totalStreak, icon: '⚡', color: colors.primary },
          ].map((stat) => (
            <View key={stat.label} style={[styles.statCard, { backgroundColor: colors.borderSubtle }]}>
              <Text style={styles.statIcon}>{stat.icon}</Text>
              <Text style={[styles.statValue, { color: stat.color }]}>{stat.value}</Text>
              <Text style={[styles.statLabel, { color: colors.textSecondary }]}>{stat.label}</Text>
            </View>
          ))}
        </View>
      </Card>

      {/* Smart alerts */}
      {insight.alerts.length > 0 && (
        <View style={{ marginTop: 12 }}>
          <Text style={[styles.insightCardTitle, { color: colors.textSecondary, marginBottom: 8 }]}>Alertas inteligentes</Text>
          <SmartAlerts alerts={insight.alerts} />
        </View>
      )}
      <View style={{ height: 80 }} />
    </ScrollView>
  );
}

// ─── Settings View ────────────────────────────────────────────────────────────
function SettingsView({ isDark, onToggleTheme }: any) {
  const { colors } = useTheme();
  return (
    <ScrollView contentContainerStyle={styles.sectionContent}>
      <View style={[styles.settingsSection, { backgroundColor: colors.surface, borderColor: colors.border }]}>
        <Text style={[styles.settingsSectionTitle, { color: colors.textSecondary }]}>APARIENCIA</Text>
        <TouchableOpacity
          onPress={onToggleTheme}
          style={styles.settingsRow}
        >
          <View style={styles.settingsLeft}>
            <Ionicons name={isDark ? 'moon' : 'sunny-outline'} size={20} color={colors.primary} />
            <Text style={[styles.settingsLabel, { color: colors.text }]}>
              {isDark ? 'Modo oscuro' : 'Modo claro'}
            </Text>
          </View>
          <View style={[styles.toggle, { backgroundColor: isDark ? colors.primary : colors.border }]}>
            <View style={[styles.toggleKnob, isDark && styles.toggleKnobOn]} />
          </View>
        </TouchableOpacity>
      </View>

      <View style={[styles.settingsSection, { backgroundColor: colors.surface, borderColor: colors.border, marginTop: 16 }]}>
        <Text style={[styles.settingsSectionTitle, { color: colors.textSecondary }]}>APP</Text>
        {[
          { label: 'Versión', value: '1.0.0' },
          { label: 'Hecho con ❤️', value: 'VYVA Team' },
        ].map((item) => (
          <View key={item.label} style={styles.settingsRow}>
            <Text style={[styles.settingsLabel, { color: colors.text }]}>{item.label}</Text>
            <Text style={[styles.settingsValue, { color: colors.textSecondary }]}>{item.value}</Text>
          </View>
        ))}
      </View>
      <View style={{ height: 80 }} />
    </ScrollView>
  );
}

const styles = StyleSheet.create({
  safe: { flex: 1 },
  menuHeader: { paddingHorizontal: 20, paddingTop: 8, paddingBottom: 12 },
  menuTitle: { fontSize: 28, fontWeight: '700', letterSpacing: -0.5 },
  menuList: { paddingHorizontal: 16, paddingTop: 8, gap: 8 },
  menuItem: {
    flexDirection: 'row', alignItems: 'center', gap: 14,
    padding: 16, borderRadius: 16, borderWidth: 1,
  },
  menuIcon: { width: 40, height: 40, borderRadius: 12, alignItems: 'center', justifyContent: 'center' },
  menuLabel: { flex: 1, fontSize: 16, fontWeight: '500' },
  menuRight: { flexDirection: 'row', alignItems: 'center', gap: 8 },
  countBadge: { paddingHorizontal: 8, paddingVertical: 3, borderRadius: 10 },
  countText: { fontSize: 12, fontWeight: '600' },
  subHeader: {
    flexDirection: 'row', justifyContent: 'space-between', alignItems: 'center',
    paddingHorizontal: 20, paddingVertical: 14, borderBottomWidth: 1,
  },
  backBtn: { width: 40, height: 40, alignItems: 'flex-start', justifyContent: 'center' },
  subTitle: { fontSize: 16, fontWeight: '600' },
  cancel: { fontSize: 16 },
  save: { fontSize: 16, fontWeight: '600' },
  sectionContent: { padding: 16 },
  floatingAdd: {
    position: 'absolute', bottom: 20, right: 20,
    width: 52, height: 52, borderRadius: 16,
    alignItems: 'center', justifyContent: 'center',
    zIndex: 10, shadowColor: '#000', shadowOpacity: 0.2, shadowRadius: 8, elevation: 5,
  },
  // Notes
  noteCard: { borderRadius: 14, borderWidth: 1, padding: 14, marginBottom: 8, gap: 6 },
  noteCardHeader: { flexDirection: 'row', justifyContent: 'space-between', alignItems: 'center' },
  noteTitle: { fontSize: 15, fontWeight: '600', flex: 1 },
  notePreview: { fontSize: 13, lineHeight: 18 },
  noteDate: { fontSize: 11 },
  noteInputTitle: { fontSize: 20, fontWeight: '600', paddingVertical: 12, borderBottomWidth: 1 },
  noteInputContent: { fontSize: 15, minHeight: 200, textAlignVertical: 'top', lineHeight: 22 },
  // Routines
  routineCard: { borderRadius: 16, borderWidth: 1, padding: 16, marginBottom: 10 },
  routineHeader: { flexDirection: 'row', justifyContent: 'space-between', alignItems: 'flex-start' },
  routineTitle: { fontSize: 16, fontWeight: '700' },
  routineType: { fontSize: 12, marginTop: 2 },
  routineRate: { fontSize: 22, fontWeight: '700' },
  routineItem: { flexDirection: 'row', alignItems: 'center', gap: 10, paddingVertical: 7 },
  routineCheck: { width: 20, height: 20, borderRadius: 5, borderWidth: 1.5, alignItems: 'center', justifyContent: 'center' },
  routineItemText: { fontSize: 14, fontWeight: '400', flex: 1 },
  routineActions: { flexDirection: 'row', gap: 8, marginTop: 12 },
  routineBtn: { flex: 1, paddingVertical: 10, borderRadius: 10, alignItems: 'center', borderWidth: 1 },
  routineBtnText: { fontSize: 13, fontWeight: '600' },
  // Goals
  goalCard: { borderRadius: 14, borderLeftWidth: 4, borderWidth: 1, padding: 14, marginBottom: 8 },
  goalHeader: { flexDirection: 'row', justifyContent: 'space-between', alignItems: 'center' },
  goalTitle: { fontSize: 16, fontWeight: '600', flex: 1 },
  goalProgress: { fontSize: 20, fontWeight: '700' },
  goalDesc: { fontSize: 13, marginTop: 4, lineHeight: 18 },
  goalDate: { fontSize: 11, marginTop: 6 },
  // Insights
  insightCardTitle: { fontSize: 11, fontWeight: '600', letterSpacing: 0.8, textTransform: 'uppercase', marginBottom: 10 },
  insightMessage: { fontSize: 15, fontWeight: '500', lineHeight: 22, marginBottom: 16 },
  insightStats: { flexDirection: 'row', justifyContent: 'space-around' },
  insightStat: { alignItems: 'center', gap: 4 },
  insightStatNum: { fontSize: 24, fontWeight: '700' },
  insightStatLabel: { fontSize: 11 },
  insightDivider: { width: 1, backgroundColor: 'rgba(128,128,128,0.2)' },
  statsGrid: { flexDirection: 'row', flexWrap: 'wrap', gap: 10, marginTop: 4 },
  statCard: { flex: 1, minWidth: '45%', padding: 14, borderRadius: 12, alignItems: 'center', gap: 4 },
  statIcon: { fontSize: 24 },
  statValue: { fontSize: 22, fontWeight: '700' },
  statLabel: { fontSize: 11, textAlign: 'center' },
  // Settings
  settingsSection: { borderRadius: 16, borderWidth: 1, overflow: 'hidden' },
  settingsSectionTitle: { fontSize: 11, fontWeight: '600', letterSpacing: 0.8, paddingHorizontal: 16, paddingTop: 12, paddingBottom: 4 },
  settingsRow: { flexDirection: 'row', justifyContent: 'space-between', alignItems: 'center', paddingHorizontal: 16, paddingVertical: 14 },
  settingsLeft: { flexDirection: 'row', alignItems: 'center', gap: 12 },
  settingsLabel: { fontSize: 15, fontWeight: '400' },
  settingsValue: { fontSize: 14 },
  toggle: { width: 44, height: 26, borderRadius: 13, justifyContent: 'center', paddingHorizontal: 3 },
  toggleKnob: { width: 20, height: 20, borderRadius: 10, backgroundColor: '#fff' },
  toggleKnobOn: { transform: [{ translateX: 18 }] },
});
